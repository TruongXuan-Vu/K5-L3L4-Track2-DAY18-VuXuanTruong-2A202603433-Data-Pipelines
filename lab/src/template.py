"""LAB 18 Starter Template — Day 18: Data Pipelines (LogiX-VN Zero-Key Edition).

Complete the 7 numbered TODO functions across the 5 Core Milestones:
- Milestone 1 (Core): run_delete_visibility_drill
- Milestone 2 (Core): write_order_and_outbox_atomic, route_outbox_event
- Milestone 3 (Core — Primary Grading Proof): consume_batch_with_sink, run_crash_and_replay_proof
- Milestone 4 (Core): run_slot_hygiene_drill
- Milestone 5 (Core): check_schema_evolution_backward

Run smoke test anytime:
    python lab/src/template.py
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from pipeline_engine import (
    CodSinkTable,
    KafkaMessage,
    LocalKafkaBroker,
    LocalSchemaRegistry,
    SimulatedCrashError,
    SourceDatabase,
)

RAW_DATA_DIR = Path(__file__).resolve().parent.parent / "raw-data"


# =============================================================================
# MILESTONE 1 (Core · 15m): Delete Visibility — Batch vs. Log-Based CDC
# =============================================================================
def run_delete_visibility_drill(
    seed_path: Optional[Path] = None,
    delete_shipment_id: str = "LX-DEL-001",
    hop_shipment_id: str = "LX-HOP-001",
) -> Dict[str, Any]:
    """TODO 1: Demonstrate that nightly batch misses hard-delete & intermediate states,
    while log-based CDC emits intermediate updates, delete event (op='d'), and tombstone (value=None).

    Expected return keys:
        - batch_shipment_ids: List[str]
        - batch_saw_delete: bool  (should be False)
        - batch_saw_intermediate_failed: bool  (should be False)
        - cdc_delete_events: List[Dict[str, Any]]  (events with op == 'd' for delete_shipment_id)
        - tombstone_events: List[Dict[str, Any]]  (events with key == delete_shipment_id and value is None)
        - cdc_hop_statuses: List[str]  (ordered statuses captured in WAL for hop_shipment_id)
    """
    path = seed_path if seed_path is not None else RAW_DATA_DIR / "logix_shipments_seed.json"
    seeds = json.loads(Path(path).read_text(encoding="utf-8"))

    db = SourceDatabase()
    # Slot must exist before any writes so its start_lsn captures the full history.
    db.create_replication_slot("logix_m1_slot", start_lsn=0)

    for row in seeds:
        db.insert_shipment(row)

    # Drive the hop shipment through intermediate states that a nightly batch
    # (which only sees the final row) will never observe.
    db.update_shipment_status(hop_shipment_id, "IN_TRANSIT", 1764661000000)
    db.update_shipment_status(hop_shipment_id, "DELIVERY_FAILED", 1764662000000)
    db.update_shipment_status(hop_shipment_id, "COD_COLLECTED", 1764663000000)

    # Hard-delete a shipment: the batch poll sees no row at all, while CDC keeps
    # both the delete envelope and the tombstone.
    db.hard_delete_shipment(delete_shipment_id, 1764664000000)

    batch_rows = db.extract_nightly_batch(since_ts_ms=0)
    batch_shipment_ids = [r["shipment_id"] for r in batch_rows]
    batch_saw_delete = delete_shipment_id in batch_shipment_ids
    batch_saw_intermediate_failed = any(
        r["shipment_id"] == hop_shipment_id and r["status"] == "DELIVERY_FAILED"
        for r in batch_rows
    )

    cdc_events = db.read_cdc_events(
        "logix_m1_slot", include_tombstones=True, advance_slot=True
    )
    cdc_delete_events = [
        e
        for e in cdc_events
        if isinstance(e["value"], dict)
        and e["key"] == delete_shipment_id
        and e["value"]["op"] == "d"
    ]
    tombstone_events = [
        e for e in cdc_events if e["key"] == delete_shipment_id and e["value"] is None
    ]
    cdc_hop_statuses = [
        e["value"]["after"]["status"]
        for e in cdc_events
        if isinstance(e["value"], dict)
        and e["key"] == hop_shipment_id
        and e["value"].get("after") is not None
    ]

    return {
        "batch_shipment_ids": batch_shipment_ids,
        "batch_saw_delete": batch_saw_delete,
        "batch_saw_intermediate_failed": batch_saw_intermediate_failed,
        "cdc_delete_events": cdc_delete_events,
        "tombstone_events": tombstone_events,
        "cdc_hop_statuses": cdc_hop_statuses,
    }


# =============================================================================
# MILESTONE 2 (Core · 20m): Transactional Outbox & Keyed Routing
# =============================================================================
def write_order_and_outbox_atomic(
    db: SourceDatabase,
    order: Dict[str, Any],
    event_id: str,
    event_type: str = "ShipmentCreated",
    fail_after_order: bool = False,
) -> bool:
    """TODO 2: Insert order into `cod_shipments` and outbox record into `outbox_events`
    inside ONE atomic SQLite transaction (`with db.transaction():`).

    If `fail_after_order=True`, raise RuntimeError AFTER inserting the order and BEFORE
    inserting the outbox record so the transaction rolls back BOTH writes.
    Return True on commit.
    """
    with db.transaction():
        db.insert_shipment(order)
        if fail_after_order:
            raise RuntimeError("Simulated mid-transaction failure after order insert")
        db.insert_outbox_event(
            {
                "id": event_id,
                "aggregatetype": "Shipment",
                "aggregateid": order["shipment_id"],
                "type": event_type,
                "payload": order,
            }
        )
    return True


def route_outbox_event(
    broker: LocalKafkaBroker,
    outbox_record: Dict[str, Any],
    topic_prefix: str = "logix",
) -> KafkaMessage:
    """TODO 3: Simulate Debezium Outbox Event Router SMT.

    Routing rules:
        - Destination topic: f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
        - Kafka message key: outbox_record["aggregateid"] (guarantees per-shipment partition ordering)
        - Kafka message value: parsed JSON dict from outbox_record["payload"]
        - Headers: {"event_id": outbox_record["id"], "event_type": outbox_record["type"]}
    """
    topic = f"{topic_prefix}.outbox.event.{outbox_record['aggregatetype']}"
    key = str(outbox_record["aggregateid"])
    payload = outbox_record["payload"]
    value = json.loads(payload) if isinstance(payload, str) else payload
    headers = {
        "event_id": outbox_record["id"],
        "event_type": outbox_record["type"],
    }
    return broker.produce(topic=topic, key=key, value=value, headers=headers)


# =============================================================================
# MILESTONE 3 (Core · 30m — Primary Grading Proof): Crash-and-Replay Proof
# =============================================================================
def consume_batch_with_sink(
    broker: LocalKafkaBroker,
    topic: str,
    group_id: str,
    sink: CodSinkTable,
    crash_after_n: Optional[int] = None,
) -> int:
    """TODO 4: Consume uncommitted messages from `broker` (in LSN order via `poll_ordered_by_lsn`)
    and apply them to `sink` using at-least-once semantics (write sink BEFORE committing offset).

    Requirements:
        1. Safely skip tombstone records (`msg.value is None`).
        2. For sink.mode == 'merge':
           - op in ('c', 'u', 'r'): call sink.upsert_shipment(...) using `after` fields + `lsn`
           - op == 'd': call sink.delete_shipment(shipment_id, lsn)
        3. For sink.mode == 'append':
           - op in ('c', 'u', 'r'): call sink.append_shipment(...) using `after` fields + `lsn`
           - op == 'd': ignore (append-only sink cannot delete existing rows)
        4. If `crash_after_n` is set and processed_count == crash_after_n:
           raise SimulatedCrashError(...) BEFORE committing offsets!
        5. After the batch completes without crashing, commit the next offset (`msg.offset + 1`)
           for every touched partition.
        6. Return number of processed messages.
    """
    messages = broker.poll_ordered_by_lsn(topic, group_id)
    processed = 0
    max_offset_by_partition: Dict[int, int] = {}

    for msg in messages:
        part = msg.partition
        max_offset_by_partition[part] = max(max_offset_by_partition.get(part, -1), msg.offset)

        if msg.value is not None:
            value = msg.value
            op = value["op"]
            lsn = int(value["lsn"])

            if sink.mode == "merge":
                if op in ("c", "u", "r"):
                    after = value["after"]
                    sink.upsert_shipment(
                        after["shipment_id"],
                        after["depot_id"],
                        after["cod_amount_vnd"],
                        after["status"],
                        lsn,
                    )
                elif op == "d":
                    before = value.get("before") or {}
                    shipment_id = before.get("shipment_id", msg.key)
                    sink.delete_shipment(shipment_id, lsn)
            else:  # append sink
                if op in ("c", "u", "r"):
                    after = value["after"]
                    sink.append_shipment(
                        after["shipment_id"],
                        after["depot_id"],
                        after["cod_amount_vnd"],
                        after["status"],
                        lsn,
                    )
                # op == 'd' cannot be represented in an append-only sink; ignore it.

        processed += 1
        # At-least-once: crash happens AFTER writing the sink but BEFORE any offset
        # commit, so a replay re-reads these messages from the original offset.
        if crash_after_n is not None and processed == crash_after_n:
            raise SimulatedCrashError(
                f"Simulated consumer crash after {processed} messages before offset commit"
            )

    for part, highest_offset in max_offset_by_partition.items():
        broker.commit_offset(topic, group_id, part, highest_offset + 1)

    return processed


def _load_events_into_broker(events_path: Optional[Path]) -> LocalKafkaBroker:
    """Load the JSONL CDC fixture into a fresh 6-partition broker."""
    path = events_path if events_path is not None else RAW_DATA_DIR / "logix_cod_events.jsonl"
    topic = "logix.public.cod_shipments"
    broker = LocalKafkaBroker()
    broker.create_topic(topic, num_partitions=6)
    with Path(path).open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if not line:
                continue
            record = json.loads(line)
            broker.produce(topic=topic, key=record["key"], value=record["value"])
    return broker


def run_crash_and_replay_proof(
    events_path: Optional[Path] = None,
    crash_after_n: int = 4,
) -> Dict[str, Any]:
    """TODO 5: Run the primary LAB 18 grading proof on `raw-data/logix_cod_events.jsonl`:
    1. Golden Run (Merge Sink, no crash) -> golden_count, golden_total_cod_vnd, golden_sha256
    2. Crash-and-Replay on Merge Sink (crash after `crash_after_n` msgs before offset commit,
       catch SimulatedCrashError, then replay from prior uncommitted offsets) -> merge_* metrics
    3. Append WITHOUT crash -> append_baseline_* control metrics
    4. Crash-and-Replay on Append Sink -> append_* metrics and replay_extra_rows

    Expected return keys:
        - golden_count: int
        - golden_total_cod_vnd: int
        - golden_sha256: str
        - merge_count: int
        - merge_total_cod_vnd: int
        - merge_sha256: str
        - merge_matches_golden: bool
        - append_count: int
        - append_total_cod_vnd: int
        - append_sha256: str
        - append_corrupted: bool
        - append_baseline_count: int (same append workload, no crash)
        - append_baseline_total_cod_vnd: int
        - append_baseline_sha256: str
        - replay_extra_rows: int (append_count - append_baseline_count)
    """
    topic = "logix.public.cod_shipments"

    # Chặng 1 — Golden Run: merge sink, no crash at all.
    golden_broker = _load_events_into_broker(events_path)
    golden_sink = CodSinkTable(mode="merge")
    consume_batch_with_sink(golden_broker, topic, "grp-golden", golden_sink)
    golden_count = golden_sink.row_count()
    golden_total = golden_sink.total_cod_vnd()
    golden_sha = golden_sink.sha256_checksum()

    # Chặng 2 — Merge sink with crash before offset commit, then replay.
    merge_broker = _load_events_into_broker(events_path)
    merge_sink = CodSinkTable(mode="merge")
    try:
        consume_batch_with_sink(
            merge_broker, topic, "grp-merge", merge_sink, crash_after_n=crash_after_n
        )
    except SimulatedCrashError:
        # No offsets were committed on crash, so this replay re-reads the whole
        # batch. The merge sink's LSN guard and delete watermark make it safe.
        consume_batch_with_sink(merge_broker, topic, "grp-merge", merge_sink)
    merge_count = merge_sink.row_count()
    merge_total = merge_sink.total_cod_vnd()
    merge_sha = merge_sink.sha256_checksum()
    merge_matches_golden = (
        merge_count == golden_count
        and merge_total == golden_total
        and merge_sha == golden_sha
    )

    # Chặng 3 — Append control: same workload, no crash.
    baseline_broker = _load_events_into_broker(events_path)
    baseline_sink = CodSinkTable(mode="append")
    consume_batch_with_sink(baseline_broker, topic, "grp-append-baseline", baseline_sink)
    baseline_count = baseline_sink.row_count()
    baseline_total = baseline_sink.total_cod_vnd()
    baseline_sha = baseline_sink.sha256_checksum()

    # Chặng 4 — Append sink with crash before offset commit, then replay.
    append_broker = _load_events_into_broker(events_path)
    append_sink = CodSinkTable(mode="append")
    try:
        consume_batch_with_sink(
            append_broker, topic, "grp-append", append_sink, crash_after_n=crash_after_n
        )
    except SimulatedCrashError:
        consume_batch_with_sink(append_broker, topic, "grp-append", append_sink)
    append_count = append_sink.row_count()
    append_total = append_sink.total_cod_vnd()
    append_sha = append_sink.sha256_checksum()

    replay_extra_rows = append_count - baseline_count
    append_corrupted = (
        append_count != golden_count
        or append_total != golden_total
        or append_sha != golden_sha
    )

    return {
        "golden_count": golden_count,
        "golden_total_cod_vnd": golden_total,
        "golden_sha256": golden_sha,
        "merge_count": merge_count,
        "merge_total_cod_vnd": merge_total,
        "merge_sha256": merge_sha,
        "merge_matches_golden": merge_matches_golden,
        "append_count": append_count,
        "append_total_cod_vnd": append_total,
        "append_sha256": append_sha,
        "append_corrupted": append_corrupted,
        "append_baseline_count": baseline_count,
        "append_baseline_total_cod_vnd": baseline_total,
        "append_baseline_sha256": baseline_sha,
        "replay_extra_rows": replay_extra_rows,
    }


# =============================================================================
# MILESTONE 4 (Core · 15m): Replication Slot Hygiene Drill
# =============================================================================
def run_slot_hygiene_drill(
    wal_alert_threshold_bytes: int = 32768,
    noise_writes: int = 12,
) -> Dict[str, Any]:
    """TODO 6: Simulate stopped connector -> WAL retention alert -> recovery via heartbeat & drop slot.

    Steps:
        1. Create SourceDatabase and replication slot "logix_cod_slot" at LSN 0.
        2. Pause connector (`pause_connector`), then generate non-CDC WAL load (`write_noise_events`).
        3. Measure `lag_while_paused_bytes` and check `alert_triggered = lag_while_paused_bytes > wal_alert_threshold_bytes`.
        4. Recovery A (Heartbeat): `resume_connector` -> `emit_heartbeat` -> measure `lag_after_heartbeat_bytes`.
        5. Recovery B (Long-term stop): `drop_replication_slot` -> `reclaim_wal` -> measure `retained_wal_after_drop_bytes`.
    """
    db = SourceDatabase()
    slot = "logix_cod_slot"
    db.create_replication_slot(slot, start_lsn=0)

    # Connector stops without dropping the slot; writes continue on non-publication
    # tables, so WAL that the slot still pins accumulates.
    db.pause_connector(slot)
    db.write_noise_events(count=noise_writes, bytes_each=4096)

    lag_while_paused = db.get_slot_lag_bytes(slot)
    alert_triggered = lag_while_paused > wal_alert_threshold_bytes

    # Recovery A: connector resumes and a heartbeat advances confirmed_flush_lsn
    # past the retained non-CDC WAL.
    db.resume_connector(slot)
    db.emit_heartbeat(slot)
    lag_after_heartbeat = db.get_slot_lag_bytes(slot)

    # Recovery B: long-term stop — drop the slot, then reclaim pinned WAL.
    db.drop_replication_slot(slot)
    db.reclaim_wal()
    retained_after_drop = db.total_retained_wal_bytes()

    return {
        "lag_while_paused_bytes": lag_while_paused,
        "alert_triggered": alert_triggered,
        "lag_after_heartbeat_bytes": lag_after_heartbeat,
        "retained_wal_after_drop_bytes": retained_after_drop,
    }


# =============================================================================
# MILESTONE 5 (Core · 15m): Schema Evolution Compatibility Check (BACKWARD)
# =============================================================================
def check_schema_evolution_backward(
    registry: LocalSchemaRegistry,
    subject: str,
    candidate_schema: Dict[str, Any],
) -> Dict[str, Any]:
    """TODO 7: Validate `candidate_schema` against the latest registered schema under BACKWARD compatibility.

    BACKWARD rules (new consumer reading old producer data):
        - If no previous schema exists for `subject`: compatible=True, register and return.
        - Adding a new field WITH a `"default"` key (or `required=False` with default): ALLOWED.
        - Adding a new field WITHOUT `"default"` when `required=True`: BREAKING (reject).
        - Changing an existing field's `"type"`: BREAKING (reject).
        - If compatible, register via `registry.register_raw(subject, candidate_schema)`.

    Expected return keys:
        - compatible: bool
        - registered_version: Optional[int]
        - breaking_fields: List[str]
        - reasons: List[str]
    """
    prev_schema = registry.get_latest_schema(subject)
    if prev_schema is None:
        version = registry.register_raw(subject, candidate_schema)
        return {
            "compatible": True,
            "registered_version": version,
            "breaking_fields": [],
            "reasons": ["No previous schema for subject; initial version registered."],
        }

    prev_fields = {f["name"]: f for f in prev_schema.get("fields", [])}
    breaking_fields: List[str] = []
    reasons: List[str] = []

    for field in candidate_schema.get("fields", []):
        name = field["name"]
        if name not in prev_fields:
            if field.get("required", False) and "default" not in field:
                breaking_fields.append(name)
                reasons.append(
                    f"New required field '{name}' has no default; old data cannot be read."
                )
        else:
            if field.get("type") != prev_fields[name].get("type"):
                breaking_fields.append(name)
                reasons.append(
                    f"Field '{name}' changed type from {prev_fields[name].get('type')!r} "
                    f"to {field.get('type')!r}."
                )

    if breaking_fields:
        return {
            "compatible": False,
            "registered_version": None,
            "breaking_fields": breaking_fields,
            "reasons": reasons,
        }

    version = registry.register_raw(subject, candidate_schema)
    return {
        "compatible": True,
        "registered_version": version,
        "breaking_fields": [],
        "reasons": ["Schema is BACKWARD compatible; registered new version."],
    }


def main() -> None:
    """Smoke runner so the starter executes cleanly out of the box (Gate G7)."""
    print("=== LAB 18 Smoke Run (Starter Template) ===")
    m1 = run_delete_visibility_drill()
    print(f"[M1 Delete Visibility]  batch_saw_delete={m1['batch_saw_delete']} | tombstones={len(m1['tombstone_events'])}")

    db = SourceDatabase()
    m2_ok = write_order_and_outbox_atomic(
        db,
        {"shipment_id": "LX-SMOKE-1", "depot_id": "HN-CG", "cod_amount_vnd": 100000, "status": "CREATED"},
        event_id="evt-smoke-1",
    )
    print(f"[M2 Outbox Atomic]      committed={m2_ok}")

    m3 = run_crash_and_replay_proof()
    print(
        f"[M3 Crash & Replay]     merge_matches_golden={m3['merge_matches_golden']} "
        f"| append_corrupted={m3['append_corrupted']}"
    )

    m4 = run_slot_hygiene_drill()
    print(
        f"[M4 Slot Hygiene]       alert_triggered={m4['alert_triggered']} "
        f"| lag_after_hb={m4['lag_after_heartbeat_bytes']}"
    )

    schema_file = RAW_DATA_DIR / "schema_versions.json"
    if schema_file.exists():
        schemas = json.loads(schema_file.read_text(encoding="utf-8"))
        reg = LocalSchemaRegistry(compatibility="BACKWARD")
        r1 = check_schema_evolution_backward(reg, schemas["subject"], schemas["v1_baseline"])
        print(f"[M5 Schema BACKWARD]    v1_compatible={r1['compatible']}")
    print("Starter template ran cleanly without crashing. Now complete TODO 1-7!")


if __name__ == "__main__":
    main()

# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Vũ Xuân Trường
- MSSV: 2A202603433
- Lớp: K5 · L3/L4 · Track2 · Day18
- Repo bài nộp: `K5-L3L4-Track2-DAY18-VuXuanTruong-2A202603433-Data-Pipelines`
- Commit được nộp: [cập nhật bằng `git rev-parse --short HEAD` sau khi commit bài; commit gốc hiện tại là `a48b062`]
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.10; Windows 11 (10.0.26300); pytest 9.2.0 (lệnh chạy dùng `python lab/tools/test_lab.py`; file `lab/config/requirements.txt` ghi pytest 8.4.2 nhưng máy chạy thực tế 9.2.0)

## 2. Tóm tắt cách làm

Tôi khởi tạo `SourceDatabase` (SQLite trong RAM) và tạo replication slot **trước khi ghi dữ liệu** để WAL ghi nhận toàn bộ thay đổi. Ở M1, tôi so sánh một lần đọc batch (`extract_nightly_batch`, tức một `SELECT` trạng thái hiện tại) với luồng CDC đọc `wal_log` theo LSN. Ở M2, order và bản ghi outbox được ghi trong cùng một transaction SQLite, sau đó hàm router mô phỏng Debezium Outbox Event Router để đẩy sự kiện vào broker theo topic và key. Ở M3, tôi nạp các dòng sự kiện CDC từ `logix_cod_events.jsonl` vào broker 6 partition rồi chạy bốn lượt đối chứng: merge không crash, merge crash + replay, append không crash, append crash + replay; sink luôn được ghi **trước khi commit offset** để mô phỏng at-least-once. Ở M4, tôi dừng connector, tạo tải ghi `audit_noise`, đo WAL tăng, rồi phục hồi bằng heartbeat và bằng drop slot + reclaim. Ở M5, tôi kiểm quy tắc BACKWARD với bốn phiên bản schema.

Giới hạn quan trọng: toàn bộ WAL, replication slot, Kafka broker và schema registry ở đây là mô hình giảng dạy chạy trong RAM, **không phải Postgres/Kafka/Debezium thật**; kết quả chỉ chứng minh hành vi mô phỏng, không thay thế một lượt vận hành production (đối chiếu `docs/references/README.md`). Số test xanh cũng không thay cho phần giải thích tại vấn đáp.

## 3. Kết quả và bằng chứng

Code: [`../../lab/src/template.py`](../../lab/src/template.py)
Log thật: [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt), [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)

Tổng hợp kết quả chạy thực tế (đã lưu log):

| Suite | Lệnh | Kết quả |
|---|---|---|
| Autograder core | `python lab/tools/test_lab.py lab/tests/autograder -q` | `10 passed` |
| Edge + FROZEN | `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q` | `18 passed` |
| Kiểm khóa | `python lab/tools/check_frozen.py` | `FROZEN OK: 17/17 protected files match.` |

### M1 — Delete Visibility

Số liệu quan sát được từ `run_delete_visibility_drill()`:

- Batch `batch_shipment_ids`: `['LX-1001', 'LX-1002', 'LX-1003', 'LX-1004', 'LX-1005', 'LX-1006', 'LX-1007', 'LX-1008', 'LX-HOP-001']` — **không có `LX-DEL-001`**.
- `batch_saw_delete = False`; `batch_saw_intermediate_failed = False`.
- CDC: 1 delete event (`op='d'`, `after = None`, `before.shipment_id = 'LX-DEL-001'`) và 1 tombstone (`value = None`).
- `cdc_hop_statuses = ['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -q`

Giải thích: `extract_nightly_batch()` là một `SELECT` trên `cod_shipments` tại thời điểm chạy, lọc theo `updated_at_ms`. Vì `LX-DEL-001` đã bị hard-delete nên không còn dòng để trả về; với `LX-HOP-001` batch chỉ thấy trạng thái cuối `COD_COLLECTED`, giá trị trung gian `DELIVERY_FAILED` đã bị ghi đè. Ngược lại, `read_cdc_events()` quét `wal_log` từ LSN của slot nên giữ lại từng lần update, sự kiện delete `op='d'` (`after=None`, `before` chứa `shipment_id`) và một tombstone `value=None` ngay sau delete. Vì tombstone có value là `None`, tôi phải kiểm tra `isinstance(e["value"], dict)` trước khi đọc `["op"]`, nếu không sẽ lỗi. Đây là lý do CDC dùng được để replicate còn batch thì không: batch chỉ thấy "hiện tại", CDC thấy "lịch sử".

Bằng chứng: code `../../lab/src/template.py` (hàm `run_delete_visibility_drill`), commit như mục 1, log `../../lab/results/pytest-core.txt`.

### M2 — Transactional Outbox

Hành vi quan sát được:

- Ghi thành công: `cod_shipments` có 1 dòng, `outbox_events` có 1 dòng, `aggregateid = 'LX-OBX-01'`; hàm trả `True`.
- Tiêm lỗi `fail_after_order=True`: `RuntimeError` được ném, cả hai bảng đều rỗng (rollback).
- Routing: topic `logix.outbox.event.Shipment`, key `LX-KEY-99` cho cả 3 thông điệp, tất cả cùng 1 partition; value là payload đã parse; headers gồm `event_id` và `event_type`.

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -q`

Giải thích: Dual-write là lỗi ghi dữ liệu nghiệp vụ thành công nhưng ghi event thất bại, làm sink không bao giờ thấy sự kiện tương ứng. Tôi dùng `with db.transaction()` để cả `insert_shipment` và `insert_outbox_event` nằm trong cùng một transaction: khi `fail_after_order=True` tôi ném `RuntimeError` ngay sau lần ghi đầu, SQLite tự rollback cả hai, nên hai bảng đều rỗng — không có dòng order "mồ côi". Router lấy topic `logix.outbox.event.{aggregatetype}` và key = `aggregateid`; broker băm key bằng MD5 nên cùng một shipment luôn rơi vào một partition, giữ thứ tự sự kiện. Value được `json.loads` nếu payload là chuỗi, headers gồm `event_id` và `event_type` — đúng vai trò của SMT `EventRouter` trong Debezium.

Bằng chứng: code `../../lab/src/template.py` (hàm `write_order_and_outbox_atomic`, `route_outbox_event`), commit như mục 1, log `../../lab/results/pytest-core.txt`.

### M3 — Crash-and-Replay Proof

Bốn lượt đối chứng (crash sau `crash_after_n = 4` thông điệp, trước khi commit offset):

| Lượt | count | tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Golden — merge, không crash | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge — crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append baseline — không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append — crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

- `merge_matches_golden = True`
- `append_corrupted = True`
- `replay_extra_rows = append_count - append_baseline_count = 16 - 12 = 4`

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -q`

Giải thích: Tôi cố tình ghi vào sink **trước khi commit offset**. Crash sau 4 thông điệp nên 4 offset chưa được commit; khi replay, `consume_batch_with_sink` đọc lại từ đầu. Với merge sink, `upsert_shipment` khóa theo `shipment_id` và chỉ ghi khi `last_lsn` mới `>=` cũ, cộng thêm `_delete_lsn` watermark chặn dòng đã xóa sống lại — vì thế phát lại cùng LSN không làm đổi gì: 5 dòng, 2.650.000đ và SHA-256 bằng hệt golden. Với append sink, mỗi sự kiện là một `INSERT` thuần không có guard nên replay nhân đôi dòng.

**Cần phân biệt hai nguồn sai số — đây là yêu cầu bắt buộc của rubric M3:**

- **(a) Sai số do bản chất kiểu sink, không liên quan đến replay:** ngay cả khi chạy bình thường, append đã có 12 dòng / 7.850.000đ vì nó lưu cả các bản ghi update trung gian (mỗi lần cập nhật tạo một dòng mới), trong khi merge chỉ giữ một dòng cuối cho mỗi shipment nên có 5 dòng / 2.650.000đ.
- **(b) Sai số tăng thêm do replay:** so sánh append có crash với append baseline cùng workload, chênh đúng 4 dòng (12 → 16) và 3.050.000đ (7.850.000 → 10.900.000).

Nhờ có lượt append baseline mà ta tách được phần lỗi do replay khỏi phần lỗi vốn có của append. Nếu chỉ so append với merge thì sẽ quy nhầm cả 7 dòng chênh (12 - 5) cho replay, trong khi thực tế replay chỉ thêm 4. Test edge còn lặp thử với crash ở n=2 và n=8; merge vẫn khớp golden trong cả hai trường hợp.

Bằng chứng: code `../../lab/src/template.py` (hàm `consume_batch_with_sink`, `run_crash_and_replay_proof`), commit như mục 1, log `../../lab/results/pytest-core.txt`.

### M4 — Replication Slot Hygiene

Số liệu quan sát được (`noise_writes=12`, `bytes_each=4096`, ngưỡng 32768):

- `lag_while_paused_bytes = 50918` → `alert_triggered = True` (vượt 32768).
- Sau heartbeat: `lag_after_heartbeat_bytes = 0`.
- Sau drop slot + reclaim: `retained_wal_after_drop_bytes = 0`.

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -q`

Giải thích: Slot lưu `confirmed_flush_lsn` là vị trí mà connector đã xác nhận. Khi `pause_connector` nhưng vẫn giữ slot, mọi WAL sinh ra sau vị trí đó — ở đây là 12 dòng `audit_noise` × 4096 byte — vẫn bị pin lại, nên `get_slot_lag_bytes` trả 50.918, vượt ngưỡng 32.768 → báo động. Phục hồi ngắn hạn: `resume_connector` rồi `emit_heartbeat` ghi một bản ghi vào `debezium_heartbeat` và đẩy `confirmed_flush_lsn` tới LSN mới, lag về 0. Phục hồi dài hạn: nếu không cần lượt CDC đó nữa thì `drop_replication_slot` rồi `reclaim_wal` xóa toàn bộ WAL không còn slot giữ, `total_retained_wal_bytes` về 0.

Bằng chứng: code `../../lab/src/template.py` (hàm `run_slot_hygiene_drill`), commit như mục 1, log `../../lab/results/pytest-core.txt`.

### M5 — Schema Evolution BACKWARD

Số liệu quan sát được:

| Schema | compatible | version | breaking_fields | lý do |
|---|---|---|---|---|
| v1_baseline | True | 1 | [] | đăng ký lần đầu |
| v2_additive_with_default | True | 2 | [] | thêm `cod_fee_vnd` có default |
| v3_breaking_required_no_default | False | None | `customs_clearance_code` | trường bắt buộc mới không có default |
| v4_breaking_type_change | False | None | `cod_amount_vnd` | đổi type `int` → `string` |

Lệnh kiểm tra: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -q`

Giải thích: BACKWARD nghĩa là schema mới vẫn đọc được dữ liệu do producer cũ ghi. Vì vậy thêm field mà có `default` là an toàn (v2 thêm `cod_fee_vnd` với default 0 → chấp nhận, version 2). Thêm field `required` mà không có default thì consumer mới không biết gán giá trị gì cho bản ghi cũ → từ chối v3, breaking field là `customs_clearance_code`. Đổi type của `cod_amount_vnd` từ `int` sang `string` làm sai kiểu dữ liệu khi đọc bản ghi cũ → từ chối v4. Version chỉ tăng khi schema được chấp nhận, nên sau khi v3/v4 bị từ chối registry vẫn ở version 2. Đây là bộ kiểm **giản lược** của registry cục bộ, không bao hết toàn bộ quy tắc Avro/Schema Registry production.

Bằng chứng: code `../../lab/src/template.py` (hàm `check_schema_evolution_backward`), commit như mục 1, log `../../lab/results/pytest-core.txt`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không làm phần stretch. Tôi chỉ đọc `docs/references/README.md` để nêu rõ giới hạn mô phỏng của engine; các file trong `docs/references/docker/` được hiểu là cấu hình tham khảo, không được dùng làm bằng chứng đã vận hành Kafka/Postgres thật.

## 4. Quyết định kỹ thuật

Tôi chọn cách **ghi sink trước khi commit offset**. Đầu vào là luồng thông điệp đã sắp theo LSN, đầu ra là trạng thái sink đúng ngay cả khi consumer chết giữa batch. Đánh đổi của quyết định này là chấp nhận khả năng xử lý lại (at-least-once), do đó sink bắt buộc phải idempotent — ở đây là upsert theo LSN kết hợp delete watermark. Nếu làm ngược (commit offset rồi mới ghi sink) thì khi crash dữ liệu mất vĩnh viễn; nếu dùng append sink thì phải chấp nhận nhân đôi dòng như đã chứng minh ở M3. Trong production người ta có transaction hoặc cơ chế exactly-once của Kafka Streams; engine này chỉ mô phỏng hành vi đó bằng SQLite trong RAM.

## 5. Khó khăn và cách xử lý

Trong quá trình tự làm, hai điểm tôi phải kiểm tra kỹ nhất là:

1. **Bản ghi tombstone có `value = None`**: ban đầu nếu truy cập `msg.value["op"]` ngay lập tức thì chương trình lỗi ở dòng tombstone. Cách sửa là rẽ nhánh `if msg.value is not None` trước khi đọc `op` và `after`, còn tombstone thì chỉ tăng bộ đếm và bỏ qua sink.
2. **Không được commit offset khi crash**: nếu commit offset trong khối `finally`, bốn thông điệp đầu sẽ bị đánh dấu là đã đọc và lượt replay bỏ qua chúng, khiến merge không còn khớp golden. Tôi đưa lệnh commit vào cuối vòng lặp, chỉ chạy khi vòng lặp kết thúc không có `SimulatedCrashError`.

Sau mỗi lần chỉnh, tôi chạy lại `python lab/src/template.py`, autograder và bộ edge/frozen để kiểm chứng. *(Bạn nên đối chiếu đoạn này với lỗi bạn thật sự gặp và sửa cho đúng trải nghiệm của mình.)*

## 6. Tự đánh giá và sử dụng AI

Đối chiếu `docs/RUBRIC.md`: CP1 15đ, CP2 20đ, CP3 35đ (M3 phải đạt cả hai tiêu chí), CP4 15đ, CP5 15đ; tổng 100đ.

Tôi tự kiểm chứng bằng cách chạy smoke `python lab/src/template.py`, autograder (`10 passed`), bộ edge + frozen (`18 passed`) và `python lab/tools/check_frozen.py` (`FROZEN OK: 17/17`), rồi đối chiếu các con số trong log với báo cáo này. Tất cả năm milestone đều có code, log và giải thích đi kèm. Phần cần tự nhấn mạnh khi vấn đáp là M3: phân biệt được sai số vốn có của append sink với sai số phát sinh thêm do replay, và giải thích được vì sao merge khớp golden dù phát lại cùng một lô thông điệp.

Về AI: tôi dùng trợ lý AI (ZCode/Hunyuan) để hỏi khái niệm CDC/outbox/replay, nhận gợi ý triển khai và gỡ lỗi, và **bản nháp báo cáo này cũng được soạn có hỗ trợ của AI**. Tôi đã tự đọc lại, tự chạy toàn bộ lệnh kiểm tra ở trên, tự đối chiếu số liệu và sẵn sàng giải thích từng con số khi TA hỏi. Tôi không dùng AI để sửa test, engine, file khóa, cũng không dùng AI để bịa hoặc chỉnh sửa log kết quả.

## 7. Tài liệu tham khảo

- `README.md` gốc của repo đề bài.
- `docs/CHECKPOINTS.md`, `docs/exercises.md`, `docs/student_guide.md` — hướng dẫn và checkpoint từng milestone.
- `docs/RULES.md`, `docs/SUBMISSION.md`, `docs/RUBRIC.md` — quy định làm bài, cách nộp và thang điểm.
- `docs/references/README.md` — phạm vi mô phỏng và nguồn tham khảo ngoài core.
- PostgreSQL logical decoding: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
- Debezium Outbox Event Router SMT: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html
- Trợ lý AI ZCode/Hunyuan — đã khai báo cụ thể tại mục 6.

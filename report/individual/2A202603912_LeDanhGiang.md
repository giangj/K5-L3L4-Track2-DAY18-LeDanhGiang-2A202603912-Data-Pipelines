# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: LÊ DANH GIANG
- MSSV: 2A202603912
- Lớp: K5 · L3/L4 · Track 2
- Repo bài nộp: `https://github.com/giangj/K5-L3L4-Track2-DAY18-LeDanhGiang-2A202603912-Data-Pipelines`
- Commit được nộp: `150c445`
- Python, hệ điều hành và phiên bản dependency thực tế:
  - Python: `3.11.9` (`3.11.9 (tags/v3.11.9:de54cf5, Apr  2 2024, 10:12:12) [MSC v.1938 64 bit (AMD64)]`)
  - Hệ điều hành: `Windows-10-10.0.26300-SP0`
  - Dependency thực tế (`lab/config/requirements.txt`): `pytest==8.4.2`

## 2. Tóm tắt cách làm

Bài thực hành Lab 18 được triển khai theo tuần tự các checkpoint từ CP0 đến CP5 trong [`../../lab/src/template.py`](../../lab/src/template.py) mà không chỉnh sửa engine, dữ liệu gốc hay bất kỳ file nào nằm trong danh sách `FROZEN`:

1. **Chuẩn bị và kiểm tra nền (CP0):** Tạo môi trường ảo `.venv` với Python 3.11.9, cài đặt `pytest==8.4.2`, xác minh toàn vẹn manifest bằng `check_frozen.py` (`FROZEN OK: 17/17 protected files match.`), chạy thử starter smoke và đổi tên báo cáo cá nhân thành `2A202603912_LeDanhGiang.md`.
2. **Luồng CDC → Outbox → Sink và kiểm soát schema/slot (CP1–CP5):**
   - **M1 (Delete Visibility):** Đọc dữ liệu hạt giống (`logix_shipments_seed.json`), thực hiện chuỗi cập nhật trạng thái trung gian cho `LX-HOP-001` và xóa cứng `LX-DEL-001`, sau đó đối chiếu truy vấn snapshot batch cuối ngày với luồng sự kiện WAL CDC (bao gồm `op='d'` và tombstone `value=None`).
   - **M2 (Transactional Outbox):** Gói thao tác ghi vào `cod_shipments` và `outbox_events` trong một SQLite transaction nguyên tử (`with db.transaction():`) để cùng commit hoặc cùng rollback khi phát sinh lỗi; mô phỏng Debezium Outbox Event Router ánh xạ sang topic `logix.outbox.event.<aggregatetype>`, dùng `aggregateid` làm message key và gắn `headers` (`event_id`, `event_type`).
   - **M3 (Crash-and-Replay Proof):** Cài đặt consumer đọc thông điệp theo thứ tự LSN (`poll_ordered_by_lsn`), ghi xuống sink trước khi commit offset (ngữ nghĩa *at-least-once*) và chạy **4 lượt đối chứng** độc lập (Merge không crash, Merge crash + replay, Append không crash, Append crash + replay) nhằm tách bạch sai lệch do chế độ sink với sai lệch phát sinh từ replay.
   - **M4 (Replication Slot Hygiene):** Tạm dừng connector, tạo tải ghi nhiễu không thuộc publication để đo độ trễ WAL vượt ngưỡng `32.768` byte, sau đó thử nghiệm hai cơ chế xử lý: `resume` + `emit_heartbeat` (đưa lag về `0`) và `drop_replication_slot` + `reclaim_wal` (giải phóng toàn bộ WAL bị giữ).
   - **M5 (Schema Evolution BACKWARD):** Kiểm tra tương thích ngược giữa schema mới và phiên bản mới nhất trên `LocalSchemaRegistry`: chấp nhận thêm trường mới có `default`, từ chối trường bắt buộc mới thiếu `default` và từ chối thay đổi `type` của trường cũ.

**Giới hạn của mô hình mô phỏng cục bộ:**
- `SourceDatabase` sử dụng SQLite `:memory:` để mô phỏng bảng OLTP, `wal_log`, `PUBLICATION_TABLES` và `replication_slots`, chưa phản ánh đầy đủ cơ chế ghi WAL vật lý, MVCC hay độ trễ mạng của PostgreSQL thật.
- `LocalKafkaBroker` định tuyến partition bằng hàm băm MD5 trên key và lưu offset consumer group trong RAM, không có replication factor, ISR hay broker failure thật.
- `CodSinkTable` dùng bộ nhớ đệm `_delete_lsn` và điều kiện `WHERE excluded.last_lsn >= cod_settlement.last_lsn` để ngăn replay sự kiện cũ làm sống lại bản ghi đã xóa; `LocalSchemaRegistry` chỉ kiểm tra tập quy tắc `BACKWARD` giản lược (thêm trường có/không có `default`, đổi `type`), không thay thế hoàn toàn quy chuẩn Avro/Protobuf Schema Registry ở môi trường production.

## 3. Kết quả và bằng chứng

- **Code bài làm:** [`../../lab/src/template.py`](../../lab/src/template.py)
- **Log kiểm thử core (M1–M5):** [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt)
- **Log kiểm thử edge cases & FROZEN:** [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt)
- **Commit gắn với kết quả kiểm thử:** `150c445`

**Các lệnh kiểm tra tổng thể đã chạy sau khi hoàn tất code:**
```powershell
.venv\Scripts\python.exe lab/tools/check_frozen.py
# Kết quả: FROZEN OK: 17/17 protected files match.

.venv\Scripts\python.exe lab/src/template.py
# Kết quả: Thoát mã 0, smoke check M1-M5 chạy hoàn chỉnh.

.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -q
# Kết quả: 10 passed in 0.06s (lưu trong ../../lab/results/pytest-core.txt)

.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
# Kết quả: 18 passed in 1.94s (lưu trong ../../lab/results/pytest-edge.txt)

.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/test_content_scope.py -q
# Kết quả: 5 passed in 0.13s
```

### M1 — Delete Visibility

- **Hành vi quan sát được (`run_delete_visibility_drill`):**
  - Luồng đọc batch cuối ngày (`extract_nightly_batch`): thu được `batch_count = 9` vận đơn (`LX-1001`..`LX-1008`, `LX-HOP-001`). Vận đơn bị xóa cứng `LX-DEL-001` hoàn toàn biến mất (`batch_saw_delete = False`) và trạng thái trung gian `DELIVERY_FAILED` của `LX-HOP-001` cũng không xuất hiện (`batch_saw_intermediate_failed = False`) do bị trạng thái cuối `COD_COLLECTED` ghi đè.
  - Luồng đọc CDC từ WAL (`read_cdc_events(..., include_tombstones=True)`): ghi nhận đầy đủ `cdc_delete_count = 1` sự kiện xóa (`op='d'` cho `LX-DEL-001`), `tombstone_count = 1` (bản ghi có `key='LX-DEL-001'` và `value=None`), đồng thời bảo toàn toàn bộ chuỗi chuyển trạng thái của `LX-HOP-001`: `cdc_hop_statuses = ['CREATED', 'IN_TRANSIT', 'DELIVERY_FAILED', 'COD_COLLECTED']`.
- **Lệnh kiểm tra, commit và đường dẫn log:**
  - Lệnh kiểm tra: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m1 -q` và chạy toàn bộ bộ test tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt) (`10 passed in 0.06s`).
  - Code: [`../../lab/src/template.py`](../../lab/src/template.py) (`run_delete_visibility_drill`).
  - Commit: `150c445`.

### M2 — Transactional Outbox

- **Hành vi quan sát được (`write_order_and_outbox_atomic`, `route_outbox_event`):**
  - Khi ghi bình thường (`fail_after_order=False`): hàm trả về `True`, dữ liệu xuất hiện đồng thời ở cả hai bảng (`shipments=1`, `outbox=1`).
  - Khi tiêm lỗi giữa hai thao tác (`fail_after_order=True`): ném `RuntimeError`, SQLite transaction tự động rollback toàn bộ nên cả hai bảng đều rỗng (`shipments=0`, `outbox=0`), loại bỏ hiện tượng *dual write* lệch trạng thái.
  - Khi định tuyến bằng `route_outbox_event` (với `topic_prefix='logix'`, `num_partitions=4` trên vận đơn `LX-M2-OK`): thông điệp được gửi vào `topic='logix.outbox.event.Shipment'`, `key='LX-M2-OK'`, `partition=3`, `offset=0`, `headers={'event_id': 'evt-ok-1', 'event_type': 'ShipmentCreated'}`.
- **Lệnh kiểm tra, commit và đường dẫn log:**
  - Lệnh kiểm tra: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m2 -q` và toàn bộ log tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
  - Code: [`../../lab/src/template.py`](../../lab/src/template.py) (`write_order_and_outbox_atomic`, `route_outbox_event`).
  - Commit: `150c445`.

### M3 — Crash-and-Replay Proof

- **Hành vi quan sát được (`consume_batch_with_sink`, `run_crash_and_replay_proof` với `crash_after_n=4` trên `logix_cod_events.jsonl`):**

| Lượt đối chứng | Chế độ sink | Crash/Replay | Số dòng (`count`) | Tổng COD (VND) | SHA-256 checksum | Ghi chú đối chứng |
|---|---|---|---:|---:|---|---|
| 1. Golden Merge | `merge` | Không crash | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | Chuẩn đối chiếu |
| 2. Merge Crash + Replay | `merge` | Crash sau 4 msg, replay | `5` | `2,650,000` | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` | `merge_matches_golden = True` |
| 3. Append Baseline | `append` | Không crash | `12` | `7,850,000` | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` | Sai lệch do bản chất append-only |
| 4. Append Crash + Replay | `append` | Crash sau 4 msg, replay | `16` | `10,900,000` | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` | `append_corrupted = True`, `replay_extra_rows = 4` |

- **Phân tích đối chứng:**
  - Ở **lượt 1 & 2**, do consumer ghi sink trước khi commit offset nên khi crash sau 4 thông điệp, 4 thông điệp đó được phát lại trong lần chạy sau. Nhờ sink `merge` thực hiện upsert lũy đẳng theo `shipment_id` kết hợp kiểm tra LSN đơn điệu và giữ dấu xóa `_delete_lsn`, kết quả sau replay khớp tuyệt đối với golden (`5` dòng, `2,650,000` VND, cùng mã SHA-256).
  - Ở **lượt 3 (Append Baseline)**, ngay cả khi không crash, sink `append` đã ghi `12` dòng (`7,850,000` VND) thay vì `5` dòng (`2,650,000` VND) vì mọi sự kiện `c/u/r` đều tạo dòng mới và sự kiện xóa `op='d'` không thể xóa dòng cũ.
  - Ở **lượt 4 (Append Crash + Replay)**, số dòng tăng từ `12` lên `16` (`replay_extra_rows = 4`) và tổng COD tăng từ `7,850,000` VND lên `10,900,000` VND: phần tăng thêm đúng bằng 4 thông điệp đã ghi trước lúc crash và bị ghi trùng lần nữa khi replay.
- **Lệnh kiểm tra, commit và đường dẫn log:**
  - Lệnh kiểm tra: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m3 -q` và toàn bộ log tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt), [`../../lab/results/pytest-edge.txt`](../../lab/results/pytest-edge.txt).
  - Code: [`../../lab/src/template.py`](../../lab/src/template.py) (`consume_batch_with_sink`, `run_crash_and_replay_proof`).
  - Commit: `150c445`.

### M4 — Replication Slot Hygiene

- **Hành vi quan sát được (`run_slot_hygiene_drill` với `wal_alert_threshold_bytes=32768`, `noise_writes=12`):**
  - Khi tạm dừng connector `logix_cod_slot` và ghi `12` sự kiện nhiễu ngoài publication, vị trí `confirmed_flush_lsn` đứng yên làm lag WAL tăng lên `lag_while_paused_bytes = 50,918` byte (`50918 > 32768`), kích hoạt cảnh báo (`alert_triggered = True`).
  - **Phương án phục hồi A (Heartbeat):** Kích hoạt lại connector và phát heartbeat (`resume_connector` -> `emit_heartbeat`), cập nhật `confirmed_flush_lsn` vượt qua các bản ghi nhiễu nên `lag_after_heartbeat_bytes = 0`.
  - **Phương án phục hồi B (Drop slot & reclaim):** Khi connector dừng dài hạn, gọi `drop_replication_slot` rồi `reclaim_wal` giúp giải phóng toàn bộ WAL bị giữ (`retained_wal_after_drop_bytes = 0`).
- **Lệnh kiểm tra, commit và đường dẫn log:**
  - Lệnh kiểm tra: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m4 -q` và toàn bộ log tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
  - Code: [`../../lab/src/template.py`](../../lab/src/template.py) (`run_slot_hygiene_drill`).
  - Commit: `150c445`.

### M5 — Schema Evolution BACKWARD

- **Hành vi quan sát được (`check_schema_evolution_backward` trên subject `logix.public.cod_shipments-value`):**
  - `v1_baseline`: `compatible = True`, `registered_version = 1`, `breaking_fields = []` (phiên bản gốc đầu tiên).
  - `v2_additive_with_default`: `compatible = True`, `registered_version = 2`, `breaking_fields = []` (thêm trường mới có giá trị `default`, consumer mới vẫn đọc được dữ liệu cũ).
  - `v3_breaking_required_no_default`: `compatible = False`, `registered_version = None`, `breaking_fields = ['customs_clearance_code']` (bị từ chối vì thêm trường bắt buộc mới `customs_clearance_code` không có `default`).
  - `v4_breaking_type_change`: `compatible = False`, `registered_version = None`, `breaking_fields = ['cod_amount_vnd']` (bị từ chối vì thay đổi kiểu dữ liệu `type` của trường `cod_amount_vnd` đã tồn tại).
- **Lệnh kiểm tra, commit và đường dẫn log:**
  - Lệnh kiểm tra: `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m5 -q` và toàn bộ log tại [`../../lab/results/pytest-core.txt`](../../lab/results/pytest-core.txt).
  - Code: [`../../lab/src/template.py`](../../lab/src/template.py) (`check_schema_evolution_backward`).
  - Commit: `150c445`.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- **Trạng thái thực hiện:** Đã **bỏ qua** phần chạy thử Docker/dbt (đây là phần tham khảo tùy chọn, 0 điểm bonus theo `docs/RUBRIC.md` và không yêu cầu nộp log pytest stretch).
- **Đối chiếu khái niệm với engine Lab 18:** Trong stack production (PostgreSQL + Debezium + Kafka + dbt), *publication* chọn bảng cần phát hành tương ứng với `PUBLICATION_TABLES` trong `SourceDatabase`; *replication slot* giữ vị trí WAL tương ứng bảng `replication_slots` và `confirmed_flush_lsn`; *Outbox Event Router SMT* bóc tách record từ bảng outbox để định tuyến topic/key/header tương ứng hàm `route_outbox_event`; còn *dbt incremental merge* xử lý hợp nhất theo khóa chính ở tầng analytical sink tương tự cơ chế của `CodSinkTable(mode='merge')`.

## 4. Quyết định kỹ thuật

- **Quyết định trọng tâm: Thứ tự xử lý *write-before-commit* kết hợp `poll_ordered_by_lsn`, tách xử lý tombstone và chế độ sink `merge` vs `append` trong `consume_batch_with_sink`.**
  - **Đầu vào / đầu ra:** Hàm nhận các thông điệp chưa commit từ `LocalKafkaBroker` theo thứ tự `(lsn, partition, offset)`, áp dụng vào `CodSinkTable` và trả về số lượng thông điệp đã xử lý; chỉ khi toàn bộ lô không gặp `SimulatedCrashError` mới gọi `broker.commit_offset(topic, group_id, part, next_off)` cho từng partition đã chạm tới.
  - **Xử lý biến thể & biên:** Các bản ghi tombstone (`msg.value is None`) được bỏ qua khi ghi sink nhưng vẫn được tính vào `processed_count` và cập nhật `next_offsets` để consumer không bị kẹt mãi ở offset của tombstone. Với `sink.mode == 'merge'`, sự kiện `op in ('c', 'u', 'r')` gọi `upsert_shipment` còn `op == 'd'` gọi `delete_shipment`; với `sink.mode == 'append'`, `op == 'd'` bị bỏ qua do bảng chỉ ghi nối tiếp.
  - **Đánh đổi:** Mô hình *at-least-once* (ghi sink trước, commit offset sau) đảm bảo không mất dữ liệu khi consumer sập giữa chừng, nhưng đánh đổi bằng việc chắc chắn phát lại thông điệp chưa commit. Nếu sink không lũy đẳng (như `append`), replay sẽ nhân bản dữ liệu như đã chứng minh ở lượt 4 của M3; do đó sink bắt buộc phải hỗ trợ merge theo khóa chính + LSN watermark hoặc bảng dedup.
  - **Phân biệt production và mô phỏng:** Ở production, thứ tự sự kiện trên nhiều partition Kafka không thể sắp xếp toàn cục bằng `poll_ordered_by_lsn` như trong bộ nhớ đơn tiến trình, mà dựa vào ordering theo từng partition cùng key (`shipment_id`) và chiến lược idempotency/watermark trên từng khóa.

## 5. Khó khăn và cách xử lý

1. **Xử lý bản ghi tombstone (`value=None`) trong CDC và Kafka consumer:**
   - *Hiện tượng:* Khi xóa bản ghi trong M1/M3, sự kiện thứ hai đi kèm với `op='d'` là tombstone có `value=None`. Nếu đọc thẳng `e["value"]["op"]` hoặc `msg.value["op"]` sẽ gặp `TypeError`.
   - *Cách xử lý:* Kiểm tra `value is not None` trước khi đọc payload, tách riêng nhánh thu thập `tombstone_events` ở M1 và ở M3 vẫn giữ bước cộng `processed_count` cùng `next_offsets` cho tombstone để offset của partition tiến lên bình thường. Kiểm tra lại bằng `test_edge_cases.py` và `autograder`.
2. **Môi trường Python và encoding log trên Windows PowerShell:**
   - *Hiện tượng:* Máy Windows không gán `python` trực tiếp trên `PATH` (cần gọi qua `.venv\Scripts\python.exe`), đồng thời lệnh `Tee-Object` mặc định của PowerShell tạo file log chuẩn UTF-16LE BOM gây khó đọc khi kiểm tra dưới dạng UTF-8.
   - *Cách xử lý:* Sử dụng thống nhất `.venv\Scripts\python.exe` và ghi lại log bằng pipeline UTF-8 (`Out-File -Encoding utf8`) mà không chỉnh sửa thủ công nội dung log, xác nhận cả `pytest-core.txt` và `pytest-edge.txt` đều là văn bản UTF-8 sạch.
3. **Tuân thủ `FROZEN.sha256` và line ending LF:**
   - *Hiện tượng:* Trên Windows, thay đổi CRLF/LF có thể làm sai lệch hash của các file khóa.
   - *Cách xử lý:* Chỉ chỉnh sửa `lab/src/template.py` và báo cáo cá nhân, chạy lại `check_frozen.py` và `test_frozen.py` sau mọi thay đổi để chắc chắn `17/17` file khóa khớp nguyên vẹn.

## 6. Tự đánh giá và sử dụng AI

### Tự đánh giá theo `docs/RUBRIC.md`

| Tiêu chí | Trọng số | Tự đánh giá | Bằng chứng đối chiếu |
|---|---:|---:|---|
| CP1 / M1 — Delete Visibility | 15 | 15/15 (dự kiến) | `run_delete_visibility_drill`, `pytest-core.txt`, phần M1 mục 3 |
| CP2 / M2 — Transactional Outbox | 20 | 20/20 (dự kiến) | `write_order_and_outbox_atomic`, `route_outbox_event`, `pytest-core.txt` |
| CP3 / M3 — Crash-and-Replay Proof | 35 | 35/35 (dự kiến) | `consume_batch_with_sink`, `run_crash_and_replay_proof`, đủ 4 lượt đối chứng |
| CP4 / M4 — Replication Slot Hygiene | 15 | 15/15 (dự kiến) | `run_slot_hygiene_drill`, lag 50.918 B > 32.768 B, heartbeat/drop về 0 |
| CP5 / M5 — Schema Evolution BACKWARD | 15 | 15/15 (dự kiến) | `check_schema_evolution_backward`, chấp nhận v1–v2, từ chối v3–v4 |
| Tham khảo Docker/dbt (không cộng điểm) | 0 | Bỏ qua | Không yêu cầu log pytest stretch |

*Lưu ý:* Điểm số tự đánh giá trên chỉ phản ánh mức độ hoàn thành trên bộ test cục bộ; số test xanh không thay thế phần kiểm tra code và vấn đáp của TA tại lớp.

### Khai báo sử dụng AI và tự kiểm chứng

- **Công cụ AI sử dụng:** Trợ lý AI lập trình trong môi trường IDE (Antigravity).
- **Mục đích sử dụng:** Hỗ trợ thiết lập fork/venv, giải thích yêu cầu từng milestone, gợi ý cài đặt TODO 1–7 trong `lab/src/template.py`, chạy lệnh kiểm thử tự động và tổng hợp số liệu thực nghiệm vào khung báo cáo.
- **Phần tự kiểm chứng của học viên:**
  - Tự chạy và kiểm tra kết quả trực tiếp của `.venv\Scripts\python.exe lab/tools/check_frozen.py` (`FROZEN OK: 17/17 protected files match.`), `.venv\Scripts\python.exe lab/src/template.py`, `autograder` (`10 passed`), `test_edge_cases.py` + `test_frozen.py` (`18 passed`) và `test_content_scope.py` (`5 passed`).
  - Đối chiếu số liệu M1–M5 thu được từ chương trình thực thi thật trên `lab/raw-data/` với nội dung báo cáo, không chỉnh sửa tay log kiểm thử.
  - Checklist trước khi nộp:
    - [x] Điền tên lớp (`K5 · L3/L4 · Track 2`) vào Mục 1 và hoàn thiện diễn đạt báo cáo.
    - [x] Commit thay đổi và cập nhật đúng commit hash (`150c445`) vào Mục 1 và Mục 3.
    - [x] Kiểm tra `git status --short`, `FROZEN OK`, các bộ pytest và push lên GitHub (`origin/main`).
    - [ ] Tự nộp link repo trên LMS trước hạn (23:59 GMT+7 ngày 02/12/2026).

## 7. Tài liệu tham khảo

- Tài liệu đề bài trong repo: `README.md`, `docs/student_guide.md`, `docs/CHECKPOINTS.md`, `docs/RUBRIC.md`, `docs/RULES.md`, `docs/SUBMISSION.md`, `docs/references/README.md`.
- Tài liệu kỹ thuật được dẫn trong `docs/references/README.md`:
  - PostgreSQL Logical Decoding Explanation: https://www.postgresql.org/docs/current/logicaldecoding-explanation.html
  - Debezium Outbox Event Router SMT: https://debezium.io/documentation/reference/stable/transformations/outbox-event-router.html

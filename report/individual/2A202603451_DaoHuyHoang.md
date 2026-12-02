# Báo cáo cá nhân — Lab 18

## 1. Thông tin

| Mục | Nội dung |
|---|---|
| Họ và tên | Đào Huy Hoàng |
| MSSV | 2A202603451 |
| Lớp | Track 2 - H201 |
| Repo bài nộp | https://github.com/hoang2k3ai/K5-L3L4-Track2-DAY18-DaoHuyHoang-2A202603451-Data-Pipelines |
| Commit được nộp | `7eb6e5f` — commit chứa code và log |
| Python, hệ điều hành và dependency | Python 3.12.10; Windows 11 (10.0.26200); pytest 8.4.2 trong `.venv`. Máy có thêm pytest 9.0.3 ở Python global nhưng log được tạo bằng `.venv`. |

---

## 2. Tóm tắt cách làm

1. **CP0:** cài `pytest==8.4.2`, chạy FROZEN OK 17/17 và smoke chạy sạch trước khi làm bài.
2. **CP1:** tạo replication slot `logix_m1_slot` **trước** khi nạp 10 vận đơn; batch chỉ thấy trạng thái hiện tại, CDC giữ lịch sử.
3. **CP2:** ghi `cod_shipments` + `outbox_events` trong một transaction ACID; router đặt topic theo `aggregatetype`, key theo `aggregateid`.
4. **CP3:** consumer ghi sink trước khi commit offset, crash sau 4 thông điệp rồi replay từ offset cũ; chạy 4 lượt đối chứng.
5. **CP4:** dừng connector làm WAL tăng lên 50.918 byte; heartbeat đưa lag về 0; drop slot + reclaim đưa WAL còn giữ lại về 0.
6. **CP5:** v1/v2 được chấp nhận; v3 (thiếu default) và v4 (đổi kiểu) bị từ chối.

**Giới hạn mô phỏng:** Em chạy trên SQLite trong RAM thay cho WAL/slot thật; broker Kafka, offset và schema registry cũng chỉ là mô hình cục bộ. Bài không chạy Postgres/Debezium thật. Phần Docker/dbt chỉ để tham khảo, không cộng điểm.

---

## 3. Kết quả và bằng chứng

Code em làm nằm ở `../../lab/src/template.py`; log thật của các lần chạy được lưu tại `../../lab/results/pytest-core.txt` và `../../lab/results/pytest-edge.txt`. Các lệnh dưới đây được chạy bằng `.venv\Scripts\python.exe` (pytest 8.4.2) và không chỉnh sửa output.

### M1 — Delete Visibility

| Hạng mục | Nội dung |
|---|---|
| Lệnh tự kiểm | `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m1 -q` |
| Kết quả | **2 passed**, exit 0 |
| Batch quan sát được | **9 dòng**; không có `LX-DEL-001`; `LX-HOP-001` chỉ còn `COD_COLLECTED` |
| CDC quan sát được | **1** event `op="d"` (before `LX-DEL-001`, after `None`); **1** tombstone (`value=None`); statuses `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED` |
| Commit / log | `7eb6e5f`; `lab/results/pytest-core.txt` |
| Giải thích | Batch đọc trạng thái hiện tại theo watermark nên mất dòng đã xóa và trạng thái trung gian. CDC đọc WAL theo LSN nên giữ toàn bộ lịch sử. Tombstone có `value=None`, phải kiểm tra `isinstance(value, dict)` trước khi đọc payload. |

### M2 — Transactional Outbox

| Hạng mục | Nội dung |
|---|---|
| Lệnh tự kiểm | `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m2 -q` |
| Kết quả | **3 passed**, exit 0 |
| Ghi thành công | 1 dòng `cod_shipments`; 1 dòng `outbox_events`; `aggregateid = LX-OBX-01` |
| Tiêm lỗi `fail_after_order=True` | Ném `RuntimeError("Simulated mid-tx failure")`; sau rollback: **0 dòng đơn**, **0 dòng outbox** |
| Routing | Topic `logix.outbox.event.Shipment`; key `LX-KEY-99`; cả 3 thông điệp cùng **partition 4**; headers `event_id = evt-1/2/3`, `event_type = ShipmentCREATED/ShipmentIN_TRANSIT/ShipmentCOD_COLLECTED`; value status `CREATED → IN_TRANSIT → COD_COLLECTED` |
| Commit / log | `7eb6e5f`; `lab/results/pytest-core.txt` |
| Giải thích | Hai lần ghi nằm trong cùng transaction nên hoặc cùng commit, hoặc cùng rollback; nhờ vậy tránh được dual write. Key = `aggregateid` đưa mọi sự kiện của một shipment vào cùng partition, giữ thứ tự xử lý. |

### M3 — Crash-and-Replay Proof

**Bốn lượt đối chứng**

| Lượt | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (Golden Run) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge có crash + replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash (baseline) | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append có crash + replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

| Hạng mục | Nội dung |
|---|---|
| Lệnh tự kiểm | `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m3 -q` |
| Kết quả | **2 passed**, exit 0. Edge test `test_multiple_crashes_still_match_golden_checksum` với `crash_after_n=2` và `8` cũng đạt. |
| `merge_matches_golden` | **True** — số dòng, tổng COD và SHA-256 của merge sau replay giống hệt Golden Run |
| `append_corrupted` | **True** — số dòng, tổng COD và SHA-256 của append khác Golden Run |
| `replay_extra_rows` | **16 − 12 = 4 dòng** |
| Phần tăng thêm do replay | Append baseline đã có 12 dòng / 7.850.000 VND vì lưu cả các lần cập nhật. Replay làm tăng thêm **4 dòng** (16 − 12). Chênh lệch giữa append (16 dòng) và merge (5 dòng) không phải hoàn toàn do replay, mà còn do append vốn đã lưu nhiều bản ghi hơn. |
| Giải thích cơ chế | Ghi sink trước khi commit offset; crash sau 4 thông điệp **trước khi commit** nên replay đọc lại từ offset 0. Merge dùng upsert + LSN guard và delete watermark nên lặp lại an toàn. Append dùng INSERT nên bị nhân đôi dòng. |
| Commit / log | `7eb6e5f`; `lab/results/pytest-core.txt` |

### M4 — Replication Slot Hygiene

| Hạng mục | Nội dung |
|---|---|
| Lệnh tự kiểm | `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m4 -q` |
| Kết quả | **1 passed**, exit 0 |
| Lag lúc dừng connector | **50.918 byte** > 32.768 byte → `alert_triggered = True` |
| Sau heartbeat | **0 byte** |
| Sau drop slot + reclaim | **0 byte** |
| Giải thích | Slot còn giữ `confirmed_flush_lsn` nên WAL không được thu hồi. Resume + heartbeat đẩy vị trí đã xác nhận. Drop slot chỉ dùng khi không cần duy trì lượt CDC đó. |
| Commit / log | `7eb6e5f`; `lab/results/pytest-core.txt` |

### M5 — Schema Evolution BACKWARD

| Schema | Kết quả | Version | Trường vi phạm |
|---|---|---:|---|
| v1 baseline | compatible `True` | 1 | — |
| v2 thêm cột có default | compatible `True` | 2 | — |
| v3 cột bắt buộc không default | compatible `False` | `None` | `customs_clearance_code` |
| v4 đổi kiểu dữ liệu | compatible `False` | `None` | `cod_amount_vnd` (`int → string`) |

| Hạng mục | Nội dung |
|---|---|
| Lệnh tự kiểm | `.venv\Scripts\python.exe lab/tools/test_lab.py lab/tests/autograder -k m5 -q` |
| Kết quả / exit code | **2 passed**, 8 deselected, exit 0 |
| Commit | `7eb6e5f`, log: `lab/results/pytest-core.txt` |
| Giải thích | BACKWARD nghĩa là schema mới vẫn phải đọc được dữ liệu do schema cũ ghi ra. v2 thêm cột có default nên hợp lệ và version tăng lên 2. v3 thêm cột bắt buộc nhưng không có default nên bị từ chối, vì dữ liệu cũ không có giá trị cho cột này. v4 đổi kiểu `cod_amount_vnd` từ `int` sang `string` nên cũng bị từ chối. Khi schema bị từ chối, kết quả trả version `None`, nên version chỉ tăng khi schema hợp lệ. Đây là bộ kiểm giản lược, không thay thế Avro/Schema Registry thật. |

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

- Trạng thái: **Không đọc** phần Docker/dbt. Đây là nội dung tham khảo, không cộng điểm và không ảnh hưởng kết quả M1–M5.
- Đối chiếu với engine: Không áp dụng.

---

## 4. Quyết định kỹ thuật

Em chọn **ghi sink trước rồi mới commit offset**, đồng thời dùng **merge/upsert kèm LSN guard** thay vì append. Lý do là consumer có thể replay sau crash, nên sink phải chịu được việc xử lý lặp lại mà không tạo dòng trùng.

| Câu hỏi | Trả lời |
|---|---|
| Quyết định | Ghi sink trước, chỉ commit offset sau khi xử lý xong batch; dùng merge + LSN guard. |
| Đầu vào | 14 bản ghi CDC, gồm duplicate `LX-2002` (`lsn=109`) và delete + tombstone `LX-2003`. |
| Đầu ra | Merge sau replay vẫn 5 dòng / 2.650.000 VND / cùng SHA-256 với Golden Run. |
| Đánh đổi | At-least-once có thể replay; sink phải idempotent. Append đơn giản nhưng bị trùng dòng khi replay. |
| Khác production | Broker/offset/SHA-256 là mô phỏng cục bộ, không phải Kafka/Debezium thật. |

---

## 5. Khó khăn và cách xử lý

| Lỗi | Cách tái hiện | Nguyên nhân | Cách sửa | Kiểm tra lại |
|---|---|---|---|---|
| pytest 8.4.2 vs 9.0.3 | `python -m pytest --version` ra 9.0.3, khác `.venv` | Lệnh `python` trỏ sang Python global thay vì môi trường của bài | Dùng `.venv\Scripts\python.exe` cho mọi lệnh chạy test | Tạo lại log: 10 passed core và 18 passed edge |

---

## 6. Tự đánh giá và sử dụng AI

| CP | Điểm rubric | Bằng chứng / ghi chú |
|---|---:|---|
| CP1 / M1 | 15 | 2/2 test, có log + bảng M1 |
| CP2 / M2 | 20 | 3/3 test, có log + bảng M2 |
| CP3 / M3 | 35 | 2/2 test + edge; bảng 4 lượt; `merge_matches_golden=True`, `append_corrupted=True` |
| CP4 / M4 | 15 | 1/1 test, có log + bảng M4 |
| CP5 / M5 | 15 | 2/2 test, có log + bảng M5 |

**Tự đánh giá:** Em ước tính đạt đủ 5 mục, tổng 100 điểm nếu bằng chứng được chấp nhận; điều kiện bắt buộc là M3 đạt cả hai tiêu chí crash/replay. Điểm chính thức do TA chấm dựa trên code, báo cáo và vấn đáp.

**Sử dụng AI:**

| Mục | Nội dung |
|---|---|
| Công cụ | OpenCode (trợ lý AI) |
| Mục đích | Em dùng để hỏi cách triển khai 7 TODO, cách đọc lỗi pytest/FROZEN; AI gợi ý và hỗ trợ điền khung, trình bày báo cáo, sau đó em rà soát lại |
| Tự kiểm chứng | Em tự chạy FROZEN, smoke, 10 test core và 18 test biên bằng `.venv`; tự đối chiếu SHA-256 và các số liệu với output |
| Phần AI không làm | AI không tạo/sửa log, không sửa test/engine/raw-data. Em đọc lại và chịu trách nhiệm nội dung nộp |

---

## 7. Tài liệu tham khảo

- `README.md`
- `docs/student_guide.md`
- `docs/CHECKPOINTS.md`
- `docs/exercises.md`
- `docs/RUBRIC.md`
- `docs/RULES.md`
- `docs/SUBMISSION.md`
- `docs/references/README.md`
- `lab/src/template.py`, `lab/src/pipeline_engine.py`

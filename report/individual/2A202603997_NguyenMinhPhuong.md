# Báo cáo cá nhân — Lab 18

Đổi tên thành MSSV_HoTen.md. Thay hướng dẫn bằng phần trình bày của bạn; không dùng AI viết thay báo cáo hoặc tạo kết quả.

## 1. Thông tin

- Họ và tên: Nguyễn Minh Phương
- MSSV: 2A202603997
- Lớp: H202
- Repo bài nộp: [K5-L3L4-Track2-DAY18-NguyenMinhPhuong-2A202603997-Data-Pipelines](https://github.com/minhphuong150505/K5-L3L4-Track2-DAY18-NguyenMinhPhuong-2A202603997-Data-Pipelines)
- Commit được nộp: `4b625e8` (mốc code M1–M5 đã kiểm thử)
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.3, Ubuntu 24.04.4 LTS, pytest 8.4.2

## 2. Tóm tắt cách làm

Mô tả luồng CDC → outbox → sink, bốn lượt đối chứng crash/replay và các checkpoint đã hoàn thành của Lab 18. Nêu giới hạn mô phỏng SQLite/Kafka/WAL cục bộ.

## 3. Kết quả và bằng chứng

Dẫn đến code `../../lab/src/template.py` và log đã tạo trong `../../lab/results`. Không thay hướng dẫn bằng số mẫu của đề nếu chưa chạy ra kết quả đó.

### M1 — Delete Visibility

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Batch không thấy LX-DEL-001 và DELIVERY_FAILED; CDC có delete, tombstone và đủ trạng thái trung gian.

### M2 — Transactional Outbox

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Ghi thành công có cả hai bảng; khi lỗi cả hai bảng rỗng; routing đúng topic, key và headers.

### M3 — Crash-and-Replay Proof

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Merge sau replay khớp golden: 5 dòng, 2.650.000 đồng và cùng SHA-256. Append từ 12 lên 16 dòng khi replay 4 thông điệp.

### M4 — Replication Slot Hygiene

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: Lag vượt 32.768 byte; heartbeat đưa lag về 0; drop slot và reclaim đưa retained WAL về 0.

### M5 — Schema Evolution BACKWARD

Ghi hành vi quan sát được, lệnh kiểm tra, commit và đường dẫn log. Giải thích bằng kết quả của bạn: v1 và v2 được chấp nhận; v3 và v4 bị từ chối với lý do và tên trường cụ thể.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

#### Ghi chú kỹ thuật S1 (bản nháp)

- **Kafka KRaft và PostgreSQL.** Compose dùng `broker,controller` trên cùng một node KRaft. Broker phục vụ việc đọc và ghi message, còn controller quản lý metadata của Kafka. PostgreSQL bật `wal_level=logical` để connector đọc thay đổi qua logical decoding. Publication `logix_pub` xác định phạm vi bảng được công bố, còn replication slot `logix_cod_slot` theo dõi vị trí đã xác nhận và giữ WAL cần thiết. Giới hạn `2GB` áp dụng cho WAL do slot giữ tại checkpoint. Trong M4, `32.768 byte` là ngưỡng cảnh báo lag của engine mô phỏng. [Docker Compose](../../docs/references/docker/docker-compose.yml) · [Apache Kafka](https://kafka.apache.org/42/operations/kraft/) · [PostgreSQL 18](https://www.postgresql.org/docs/18/runtime-config-replication.html)
- **Debezium và Transactional Outbox.** `topic.prefix=logix` đặt tiền tố topic, còn `plugin.name=pgoutput` chọn plugin logical decoding. Với `tombstones.on.delete=true`, connector phát thêm message có value `null` sau sự kiện delete, tương ứng với M1. Heartbeat cập nhật bảng `debezium_heartbeat` mỗi 30 giây để connector có thay đổi mà đọc và xác nhận LSN, tương ứng với M4. Cấu hình `signal.data.collection` chỉ định bảng `public.debezium_signal` để nhận yêu cầu như incremental snapshot. Event Router chỉ áp dụng cho topic outbox, lấy `aggregatetype` để chọn topic đích và `aggregateid` làm Kafka key để sự kiện của cùng vận đơn vào cùng partition, như trong M2. [Cấu hình connector](../../docs/references/docker/debezium-postgres-connector.json) · [Tài liệu Debezium](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) · [Code M2](../../lab/src/template.py)
- **dbt và sink M3.** `append_new_columns` cho phép thêm cột vào bảng đích khi chạy incremental, còn các dòng lịch sử cần backfill riêng nếu muốn điền giá trị cho cột mới. Bộ lọc `op is not null` bỏ tombstone trước khi `row_number()` chọn sự kiện mới nhất theo LSN cho mỗi `shipment_id`, đồng thời giữ sự kiện delete để xử lý. Model dbt đánh dấu dòng đã xóa bằng `is_deleted=true`, còn sink Python xóa dòng khỏi bảng kết quả và giữ LSN xóa để sự kiện cũ khi replay không khôi phục dòng đó. [Model dbt](../../docs/references/docker/dbt_fct_cod_settlement.sql) · [Tài liệu dbt](https://docs.getdbt.com/docs/build/incremental-models) · [Engine mô phỏng](../../lab/src/pipeline_engine.py)

## 4. Quyết định kỹ thuật

Chọn một quyết định ảnh hưởng kết quả, giải thích đầu vào/đầu ra và đánh đổi. Phân biệt khái niệm production với phần engine mô phỏng.

## 5. Khó khăn và cách xử lý

Ghi lỗi thực tế, cách tái hiện, sửa đổi và kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

Đối chiếu từng CP với docs/RUBRIC.md, nêu phần chưa đạt. Ghi công cụ AI, mục đích sử dụng và việc bạn đã tự kiểm chứng.

## 7. Tài liệu tham khảo

Liệt kê nguồn và phần tham khảo, hoặc ghi không dùng nguồn ngoài.

# Báo cáo cá nhân — Lab 18 Data Pipelines

## 1. Thông tin

| Mục | Giá trị |
|---|---|
| Họ và tên | Nguyễn Huy Thứ |
| MSSV | 2A202603356 |
| Lớp | L3L4-track2-H201 |
| Repo bài nộp | [Repo cá nhân trên GitHub](https://github.com/Teddyy1101/K5-L3L4-Track2-DAY18-NguyenHuyThu-2A202603356-Data-Pipelines) |
| Commit được nộp | [669f9d0838531f7377a88ee17690eb200c6bcb38](https://github.com/Teddyy1101/K5-L3L4-Track2-DAY18-NguyenHuyThu-2A202603356-Data-Pipelines/commit/669f9d0838531f7377a88ee17690eb200c6bcb38) |
| Môi trường | Windows, PowerShell, Python 3.14.10, pytest 8.4.2 |

## 2. Tóm tắt cách làm

Lab dùng dữ liệu vận đơn tổng hợp LogiX-VN. CDC đọc lịch sử thay đổi từ WAL, transactional outbox gắn sự kiện với giao dịch ghi vận đơn, còn consumer cập nhật sink tổng hợp tiền COD. Bốn lượt đối chứng kiểm tra ảnh hưởng của crash và replay đối với hai kiểu sink. Nguồn, broker, WAL và schema registry được mô phỏng cục bộ bằng SQLite và các lớp Python của đề.

## 3. Kết quả và bằng chứng

FROZEN khớp **17/17 file**. Hai lượt tự kiểm dùng `lab/tools/test_lab.py` cho kết quả **10 test core đạt** và **18 test edge/FROZEN đạt**. [Mã nguồn](../../lab/src/template.py) · [Log core](../../lab/results/pytest-core.txt) · [Log edge/FROZEN](../../lab/results/pytest-edge.txt)

### M1 — Delete Visibility

Batch chỉ đọc trạng thái hiện tại. Sau khi xóa cứng, `LX-DEL-001` vắng mặt trong batch và `LX-HOP-001` chỉ còn trạng thái `COD_COLLECTED`. CDC giữ thứ tự thay đổi `CREATED` → `IN_TRANSIT` → `DELIVERY_FAILED` → `COD_COLLECTED`, đồng thời ghi một delete có `op="d"` và một tombstone có `value=None` cho `LX-DEL-001`.

### M2 — Transactional Outbox

Vận đơn và sự kiện outbox được ghi trong cùng một transaction. Ca thành công ghi vào cả hai bảng. Ca tiêm lỗi giữa hai lần ghi rollback và để cả hai bảng rỗng trên cơ sở dữ liệu mới. Router phát sự kiện vào `logix.outbox.event.Shipment`, đặt `event_id` và `event_type` trong headers, đồng thời dùng `aggregateid` làm Kafka key để các sự kiện cùng vận đơn vào cùng partition.

### M3 — Crash-and-Replay Proof

Mỗi lượt bắt đầu với broker và sink mới. Với hai lượt có crash, consumer dừng sau thông điệp thứ tư, trước khi commit offset, rồi tiếp tục trên cùng broker, consumer group và sink. Bảng dưới lấy từ lượt đo trực tiếp hàm `run_crash_and_replay_proof()` do Codex chạy. Hai log của người học xác nhận các test M3 liên quan đã đạt. [Dữ liệu CDC](../../lab/raw-data/logix_cod_events.jsonl)

| Lượt đối chứng | Số dòng | Tổng COD (VND) | SHA-256 |
|---|---:|---:|---|
| Merge không crash (golden) | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge crash rồi replay | 5 | 2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash | 12 | 7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append crash rồi replay | 16 | 10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp golden cả ba phép đo. Append không crash đã có 12 dòng vì giữ cả các lần cập nhật. So với mốc append này, replay làm tăng **4 dòng** và **3.050.000 VND**.

### M4 — Replication Slot Hygiene

Khi connector bị pause và nguồn tiếp tục ghi, WAL lag đo được **50.918 byte**, vượt ngưỡng cảnh báo **32.768 byte**. Sau khi resume và phát heartbeat, slot tiến đến LSN mới và lag về **0 byte**. WAL giữ lại cũng về **0 byte** sau khi drop slot và reclaim.

### M5 — Schema Evolution BACKWARD

Registry đăng ký v1 và chấp nhận v2 vì `cod_fee_vnd` có mặc định `0`. v3 bị từ chối vì bổ sung trường bắt buộc `customs_clearance_code` thiếu mặc định. v4 bị từ chối vì đổi kiểu `cod_amount_vnd` từ `int` sang `string`. Phiên bản mới nhất vẫn là v2. [Dữ liệu schema](../../lab/raw-data/schema_versions.json)

## 4. Quyết định kỹ thuật

Consumer ghi vào sink trước và chỉ commit offset khi cả batch hoàn tất. Nếu crash xảy ra giữa hai bước, thông điệp có thể được phân phối lại. Merge dùng khóa vận đơn và kiểm tra LSN trong engine để sự kiện cũ không ghi đè trạng thái mới hoặc làm xuất hiện lại dòng đã xóa. Append giữ lịch sử từng lần ghi nên replay có thể thêm dòng trùng. Kết quả đo áp dụng cho engine mô phỏng của lab.

# 🛠 Chi Tiết Code & Hệ Thống Đã Bổ Sung (Implementation Details)

Tài liệu này giải thích toàn bộ những thay đổi về Code, Config, API và Docker hạ tầng đã được thêm vào project để phục vụ cho bộ Kafka Test Plan.

---

## 1. Thành phần Producer (`order-service`)

**Vai trò:** Đóng vai trò là nguồn phát sinh dữ liệu (Source) cho tất cả các Test Case.

**Code đã sửa:**
- File: `order-service/src/main/java/com/example/order_service/controller/FloodTestController.java`
- **Logic:** Viết lại API flood hoàn toàn mới để thay thế bản cũ (chỉ gửi 10k messages hardcode).
- **API đã thêm:**
  - `GET /api/test/flood?count={N}&ratePerSec={R}`: Bắn `N` messages. Nếu `R > 0`, Producer sẽ chủ động `Thread.sleep` để giữ tốc độ chính xác ở `R` msg/giây. Nếu `R = -1`, bắn max tốc độ. Dùng list Thread Pool ảo để không block HTTP request.
  - `GET /api/test/status`: Trả về tổng số messages đã được produce thành công (quản lý bằng `AtomicLong` trong RAM để tốc độ truy xuất cực nhanh).

---

## 2. Các Consumers Hiện Tại (`payment`, `inventory`, `notification`)

**Vai trò:** Lắng nghe topic `order-events`. Cần được "độ" lại để có thể giả lập lỗi, giả lập lag (chậm chạp) một cách linh hoạt lúc test mà không cần đụng vào database/code gốc quá nhiều.

**Code đã sửa/thêm (Áp dụng chung cho cả 3 service):**
1. **Config Bean (`TestConfig.java`)**:
   - Thêm class cấu hình bean trả về 2 biến `AtomicLong delayMs` và `AtomicLong processedCount`. Đây là các biến chia sẻ global lưu trên RAM.
2. **API Control (`TestController.java`)**: 
   - `POST /api/test/delay?ms={X}`: Bơm độ trễ `X` ms vào biến RAM `delayMs`.
   - `DELETE /api/test/delay`: Reset delay về 0.
   - `GET /api/test/stats`: Trả về số lượng đã xử lý (`processedCount`).
3. **Consumer Listener (`OrderEventListener.java`)**:
   - Tiêm (Inject) 2 biến `delayMs` và `processedCount` vào.
   - **Logic mới:** Khi vừa nhận message từ Kafka `onMessage()`, check xem `delayMs` có lớn hơn 0 không. Nếu có -> gọi `Thread.sleep(delayMs)` giả lập thời gian CPU/DB đang bị kẹt. Sau đó mới xử lý tiếp và `processedCount.incrementAndGet()`.

**Cấu hình Đặc biệt (`application.yaml` của Payment):**
- Bật tính năng **Exactly-Once Semantics (EOS)** cho payment producer (payment thỉnh thoảng sẽ order ngược lại event ra ngoài):
  ```yaml
  spring.kafka.producer:
    acks: all
    retries: 2147483647
    properties:
      enable.idempotence: true
  ```
- *Mục đích:* Dành cho **TC8**, đảm bảo khi Kafka Broker sập, Payment retry gửi lại event sẽ không bao giờ bị đúp dữ liệu.

---

## 3. Các Consumer Mới Hoàn Toàn (`fraud-detection` & `analytics`)

Để chứng minh sức mạnh của Kafka so với REST API, em đã clone và tạo thêm 2 service mới tinh (chỉ chứa Logic Kafka trơn, không dính dáng MySql để run cho lẹ).

**A. `fraud-detection-service` (Test Fan-out - TC6)**
- **Vai trò:** Chứng minh khả năng thêm service mới nhận số liệu data cũ mà Producer (`order`) không cần sửa code.
- **Config:** Dùng Kafka Consumer Group mới tinh: `fraud-detection-group` (Port `8005`). Nó sẽ tự động đọc lại cạn sạch data từ Topic từ trước tới nay.
- **Logic:** Chỉ có `OrderEventListener` nhận data, log ra console và cộng biến `processedCount`.

**B. `analytics-service` (Test Multi-Group - TC9)**
- **Vai trò:** Đóng vai trò một service "chậm chạp" chuyên đi lưu log phân tích (chậm bẩm sinh).
- **Config:** Dùng Kafka Consumer Group mới: `analytics-group` (Port `8006`).
- **Logic:** Em hardcode sẵn một cấu hình khởi tạo `delayMs = 500` (được chích từ `application.yaml` qua `CONSUMER_DELAY_MS`). Nghĩa là mặc định nó mất 0.5s để xử lý 1 message. Cố tình làm vậy để chứng minh ở TC9 là "thằng Analytics có lag cỡ nào thì Payment cũng không bị ảnh hưởng vì Kafka quản lý Offset độc lập cho từng Group".

---

## 4. Hệ Sinh Thái Docker (`docker-compose.yml`)

Thay vì chỉ có 1 con Kafka đơn lẻ, docker-compose đã được nâng cấp bành trướng để test tính chịu lỗi thực tế:

1. **Cụm 3 Broker Kafka (`kafka1`, `kafka2`, `kafka3`) + 1 Zookeeper:**
   - Các API service vẫn trỏ tới `kafka1:29092,kafka2:29092`.
   - *Mục đích:* Test **TC3 & TC8 (Fault Tolerance)**. Khi ta thô bạo dùng lệnh `docker kill kafka2`, cluster Kafka sẽ tự động Re-balance Leader, data không mất một hạt nào và Producer vẫn gửi tiếp được.
2. **Bộ Monitor Kafka:**
   - **Kafka-exporter** (`danielqsj/kafka-exporter`): Tools chuyên trích xuất Consumer Lag trực tiếp từ Kafka Broker.
   - **Prometheus**: Thu thập số liệu do kafka-exporter xuất ra.
   - **Grafana (Port 3000)**: Build UI Dashboard biểu đồ Lag thời gian thực. Giúp anh nhìn vào dashboard thấy ngay đường lag màu đỏ chót nhô lên khi ta chạy Backpressure (TC7).
3. **Các Service App:** Embed toàn bộ 5 Consumer services + 1 Producer để `docker compose up` 1 phát là tự link mạng nội bộ (`demo-kafka_default`).

---

## 5. Các Shell Script / PowerShell (`scripts/`)

Thay vì anh gõ `curl` bằng tay mù mỏi, em viết các kịch bản chạy rẹt rẹt:
- Các file `tc1-throughput.sh` -> `tc9-multi-group.sh`: Chứa curl API tương đương từng kịch bản, tự động call `/api/test/delay` trước, rồi call `flood`, rồi in kết quả.
- Tích hợp thêm file PowerShell `run-tests-with-logs.ps1` để tự động chạy call và tail theo cả internal logs trực tiếp từ Docker in ra file Report.

---
**Tóm lại:** Em thiết kế để biến cluster Spring Boot của anh thành một "sàn đấu mô phỏng" (Simulation Sandbox). Mọi độ trễ, throughput, lag đều điều khiển được hoàn toàn thông qua HTTP REST API Controller, hoàn toàn độc lập với DB vật lý, vì vậy Test Run được hàng ngàn Req/s mà máy anh không bị treo.

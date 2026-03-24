# KAFKA vs REST/RPC
### Test Cases · Kịch bản · Công cụ
**Message-Oriented Middleware Performance & Use Case Testing**

---

## Tổng quan: Vấn đề REST/RPC → Giải pháp Kafka

| Vấn đề REST/RPC | Kafka giải quyết | Test Case tương ứng |
|---|---|---|
| Blocking & timeout khi service chậm | Async + backpressure tự nhiên | TC7: Backpressure |
| Cascade failure khi 1 node down | 0 message loss, store-and-forward | TC3: Broker Failure |
| Fan-out = N API calls, phải sửa Producer | Fan-out = subscribe thêm group, 0 code change | TC6: Fan-out |
| Throughput thấp, latency tăng khi load | Distributed log, >1M msg/s | TC1: Throughput |
| Scale khó, coupled với consumer | Consumer group, linear scale | TC2: Horizontal Scaling |
| Không có audit log / replay | Offset-based replay toàn bộ history | TC4: Event Replay |
| Retry dễ tạo duplicate | Exactly-once semantics native | TC8: Exactly-once |
| Latency tăng vọt dưới high load | P99 < 15ms tại 1M msg/s | TC5: P99 Latency |
| Consumer nhanh chậm ảnh hưởng nhau | Offset độc lập per group | TC9: Multi Consumer Group |

---

## Công cụ Test

| Công cụ | Loại | Dùng cho | Cài đặt / Ghi chú |
|---|---|---|---|
| kafka-producer-perf-test | Built-in Kafka | TC1, TC5 - Throughput & Latency | Có sẵn trong Kafka bin/ |
| kafka-consumer-perf-test | Built-in Kafka | TC1 - Consumer throughput | Có sẵn trong Kafka bin/ |
| kafka-e2e-latency | Built-in Kafka | TC5 - End-to-end latency | Có sẵn trong Kafka bin/ |
| kafka-consumer-groups.sh | Built-in Kafka | TC7 - Monitor consumer lag | Có sẵn trong Kafka bin/ |
| OpenMessaging Benchmark | Benchmark framework | TC1, TC2 - So sánh cross-system | github.com/openmessaging/benchmark |
| k6 + xk6-kafka | Load testing | TC1, TC6, TC7 - Realistic traffic | npm install k6 + build xk6 |
| Apache JMeter | Load testing | TC1, TC5 - HTTP + Kafka plugin | jmeter.apache.org |
| Kafka Exporter | Monitoring | Tất cả TC - Consumer lag metrics | docker: danielqsj/kafka-exporter |
| Prometheus + Grafana | Monitoring dashboard | Tất cả TC - Real-time visualization | Dashboard ID: 7589 |
| Chaos Monkey / kill -9 | Fault injection | TC3, TC8 - Broker failure simulation | docker kill \<container\> |

---

## TEST CASE TC-1: Throughput — Sức chịu tải ở cửa ngõ (Ingestion Rate)
> *Chứng minh năng lực hứng chịu lượng tải khổng lồ (Flood) của kiến trúc Async Kafka so với REST/RPC đồng bộ.*

**Mục tiêu:** Bắn hàng chục ngàn orders/phút. So sánh khả năng chịu tải (Throughput) của API cửa ngõ khi ủy quyền lưu trữ cho Kafka (Non-blocking) so với khi dùng REST/RPC gọi chéo tuần tự (Blocking).

**Setup:** 12 partitions · 12 Producer instances · 12 Consumer instances per group

### Bước 1: Kafka built-in perf test

```bash
# Producer throughput
kafka-producer-perf-test.sh \
  --topic order-created \
  --num-records 1000000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all

# Consumer throughput
kafka-consumer-perf-test.sh \
  --bootstrap-server localhost:9092 \
  --topic order-created \
  --messages 1000000 \
  --group perf-test-group
```

### Bước 2: REST API stress test (để so sánh HTTP overhead)

```bash
# Script bash đơn giản
for i in {1..100000}; do
  curl -s -X POST http://localhost:8080/orders/create \
    -H "Content-Type: application/json" \
    -d "{\"orderId\":\"ORDER-$i\",\"amount\":$((RANDOM%1000))}" &
done

# Hoặc dùng k6 để realistic load pattern
k6 run --vus 50 --duration 60s producer_script.js
```

### Kết quả mong đợi

| Mô hình Hệ thống | Throughput Tối Đa | Nguyên nhân gây Nút thắt cổ chai (Bottleneck) |
|---|---|---|
| Máy chủ Kafka (Native) | > 500.000 msg/s | Không mở Port dư thừa, ghi tuần tự lên đĩa cực nhanh kèm nén (Batching). |
| Gọi API dùng Kafka đệm ✅ | ~ 50.000 req/s | Do nghẽn mào đầu HTTP (HTTP Overhead) mở/đóng kết nối, nhưng Thread rảnh tay lập tức. |
| REST/RPC gọi chéo (Sync) | ~ 2.000 - 5.000 req/s | Cạn kiệt Thread Pool (Pool Exhaustion), dính Timeout 503 do phải đứng chờ các service dưới làm xong. |

**Kafka advantage:** Luồng (Thread) trên Order Service không bị "chôn chân" đứng chờ các Down-stream service xử lý. API hứng giao dịch đẩy cấp tốc hết vào bộ nhớ đệm Kafka rồi trả kết quả cho User ngay. Giải quyết triệt để nguy cơ sập cổng API lúc Flash Sale.

---

## TEST CASE TC-2: Horizontal Scaling — Linear Scale với Consumer Group
> *Thêm consumer → throughput tăng tuyến tính, không đổi code*

**Mục tiêu:** Demo Kafka tự động rebalance partition khi thêm consumer, throughput tăng tuyến tính.

### Kịch bản thực hiện

1. **Bước 1:** Khởi động 1 Payment Service consumer, đo baseline throughput và latency
2. **Bước 2:** Thêm Payment Service thứ 2 cùng group-id → Kafka tự trigger rebalance (<5s)
3. **Bước 3:** Quan sát partition reassignment trong logs
4. **Bước 4:** Thêm Payment Service thứ 3 → verify linear scale
5. **Bước 5:** Scale xuống 1 instance → verify graceful rebalance

### Monitor rebalance

```bash
# Watch partition assignment real-time
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group order-processing-group \
  --describe
```

### Kết quả mong đợi

| Số Consumer | Throughput (orders/phút) | Latency avg | Rebalance time |
|---|---|---|---|
| 1 | 100 | 50ms | - |
| 3 | 300 | 45ms | <5s |
| 6 | 600 | 42ms | <5s |
| 12 (= số partition) ✅ | 1.200 | 40ms | <5s |
| 13+ (vượt partition) | 1.200 (không tăng thêm) | 40ms | N/A |

**Kafka advantage:** Số consumer hiệu quả = số partition. Tăng partition → tăng throughput ceiling. REST/RPC không có cơ chế này native.

---

## TEST CASE TC-3: Fault Tolerance — Broker Failure & 0 Message Loss
> *Kafka tiếp tục hoạt động khi 1/3 broker down*

**Setup:** 3 Kafka brokers · replication-factor=3 · min.insync.replicas=2 · acks=all

### Kịch bản

```bash
# Terminal 1: Chạy producer liên tục
while true; do
  curl -X POST http://localhost:8080/orders/create \
    -d "{\"orderId\":\"ORDER-$(date +%s%N)\"}" -s
  sleep 0.01
done

# Terminal 2: Monitor consumer
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processing-group --describe --watch

# Terminal 3: Kill broker 1 giữa chừng
docker kill kafka-broker-1

# Terminal 4: Verify 0 message loss
# Đếm tổng message đã produce vs đã consume
```

### Kết quả mong đợi

| Metric | Kafka (3 brokers) ✅ | RabbitMQ | REST/RPC direct |
|---|---|---|---|
| Message loss khi kill 1 node | 0 (0%) | ~15% mất | 100% in-flight mất |
| Recovery time | <5s (leader election) | ~30s | Phụ thuộc circuit breaker |
| Producer bị ảnh hưởng | Không (tự retry) | Có thể block | Block ngay lập tức |
| Consumer bị ảnh hưởng | Đọc từ replica tự động | Manual failover | N/A |

**Kafka advantage:** Replication factor + ISR (In-Sync Replicas) đảm bảo 0 data loss. Leader election tự động <5s. REST/RPC không có cơ chế này.

---

## TEST CASE TC-4: Event Replay — Đọc lại lịch sử từ offset bất kỳ
> *REST/RPC không có cơ chế này native*

**Scenario:** Fraud Detection Service mới được deploy, cần đọc lại toàn bộ 50.000 orders của tuần trước để xây dựng model.

### Kịch bản

```bash
# Bước 1: Gửi 50k orders (simulate lịch sử)
kafka-producer-perf-test.sh \
  --topic order-created --num-records 50000 \
  --record-size 1000 --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092

# Bước 2: Reset offset về đầu để replay
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group fraud-detection-group \
  --topic order-created \
  --reset-offsets --to-earliest \
  --execute

# Bước 3: Reset về timestamp cụ thể
kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group analytics-group \
  --topic order-created \
  --reset-offsets --to-datetime 2025-01-01T00:00:00.000 \
  --execute

# Bước 4: Verify đúng 50k events, đúng thứ tự
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic order-created --from-beginning \
  --max-messages 50000 | wc -l
```

### So sánh

| REST/RPC (không có replay) | Kafka (replay native) |
|---|---|
| Dữ liệu lịch sử = chỉ ở Database | Mọi event lưu trên disk theo retention window |
| Deploy service mới = không có data để bootstrap | Reset offset = replay từ bất kỳ thời điểm |
| Phải implement Event Sourcing thủ công | Nhiều group đọc cùng lúc, không ảnh hưởng nhau |
| Không thể re-process khi có bug logic | Debug bằng cách replay với logic mới |

---

## TEST CASE TC-5: P99 Latency Under High Load
> *Kafka duy trì latency thấp khi tăng từ 10k → 1M msg/s*

**Mục tiêu:** Đo p50/p95/p99 latency ở các mức tải khác nhau. So sánh với RabbitMQ và ActiveMQ.

```bash
# Kafka built-in latency test
kafka-producer-perf-test.sh \
  --topic order-created \
  --num-records 1000000 \
  --record-size 1000 \
  --throughput -1 \
  --producer-props bootstrap.servers=localhost:9092 acks=all

# Output mẫu:
# 1000000 records sent, 523000.0 records/sec (523.0 MB/sec),
# 3.5 ms avg latency, 287.0 ms max latency,
# 2 ms 50th, 6 ms 95th, 15 ms 99th, 287 ms 99.9th

# End-to-end latency test
kafka-e2e-latency.sh localhost:9092 order-created 10000
```

### Kết quả mong đợi

| Tải (msg/s) | Kafka p99 ✅ | RabbitMQ p99 | ActiveMQ p99 |
|---|---|---|---|
| 10.000 | < 5ms | ~30ms | ~50ms |
| 50.000 | < 8ms | ~80ms | ~120ms |
| 100.000 | < 12ms | ~120ms | > 200ms |
| 1.000.000 | < 15ms | Timeout | Timeout |

---

## TEST CASE TC-6: Fan-out — Thêm Consumer không cần sửa Producer
> *Điểm mạnh nhất của Kafka so với REST fan-out*

**Scenario:** Thêm Fraud Detection Service vào hệ thống đang chạy production, không downtime, không sửa Order Service.

### Kịch bản

1. **Bước 1:** Hệ thống đang chạy — Order Service produce liên tục, 3 consumer group (payment, inventory, notification) đang hoạt động
2. **Bước 2:** Deploy Fraud Detection Service với group-id mới: `fraud-detection-group`
3. **Bước 3:** Fraud Detection tự subscribe topic `order-created` từ offset hiện tại
4. **Bước 4:** Verify: 3 group cũ vẫn nhận đủ message, fraud group nhận được từ lúc join
5. **Bước 5:** Dừng Fraud Service → 3 group kia không bị ảnh hưởng

### So sánh

| REST fan-out (N services) | Kafka fan-out (N consumer groups) |
|---|---|
| Order Service phải gọi N API endpoints | Order Service chỉ produce 1 lần vào topic |
| Thêm service mới = sửa Order Service + redeploy | Thêm service mới = subscribe group mới, 0 code change |
| Tổng latency = sum latency của N calls | Latency Order = latency produce (~2ms) |
| 1 consumer chậm → Order Service bị block | Consumer chậm → consumer lag tăng, Producer unaffected |
| N services down → Order Service nhận N lỗi | N consumers down → message vẫn lưu trong topic |

**Kafka advantage:** O(1) cost khi thêm consumer. REST fan-out là O(N). Đây là "wow moment" nhất cho audience.

---

## TEST CASE TC-7: Backpressure — Consumer Lag khi Traffic Spike
> *REST/RPC timeout và mất data; Kafka buffer và tự phục hồi*

**Scenario:** Payment Service đột ngột chậm do DB lock. Simulate bằng `Thread.sleep(500ms)` trong Payment consumer.

### Kịch bản thực hiện

```bash
# Bước 1: Chạy producer tốc độ 1000 msg/s
kafka-producer-perf-test.sh --topic order-created \
  --num-records 1000000 --throughput 1000 \
  --record-size 1000 \
  --producer-props bootstrap.servers=localhost:9092

# Bước 2: Monitor consumer lag real-time
watch -n 1 kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group order-processing-group --describe

# Bước 3: Inject delay vào Payment Service
# Thêm Thread.sleep(500) vào @KafkaListener method
# → Consumer lag sẽ tăng lên

# Bước 4: Remove delay → lag tự về 0
# Verify: Total messages in = Total messages processed
```

### Kết quả mong đợi

| Tình huống | REST/RPC | Kafka ✅ |
|---|---|---|
| Payment chậm 500ms/req | Order Service bị block 500ms/req | Consumer lag tăng, Producer không bị ảnh hưởng |
| Payment down 5 phút | 503 errors, orders mất | Backlog tích lũy, tự xử lý khi phục hồi |
| Orders trong thời gian down | MẤT HOÀN TOÀN | 100% preserved trong topic |
| Phục hồi sau incident | Cần manual retry / replay | Tự động từ offset đang lag |

**Kafka advantage:** Topic là buffer vô hạn (theo disk). Backpressure tự nhiên: consumer xử lý theo tốc độ riêng mà không ảnh hưởng producer.

---

## TEST CASE TC-8: Exactly-Once — Không Duplicate khi Broker Crash
> *Critical cho hệ thống thanh toán*

**Scenario:** Gửi 1000 payment transactions. Kill broker leader giữa chừng. Verify: đúng 1000, 0 duplicate, 0 missing.

### Config Producer (Spring Boot application.yml)

```yaml
spring:
  kafka:
    producer:
      acks: all                      # Chờ tất cả ISR acknowledge
      retries: 2147483647            # Retry vô hạn
      properties:
        enable.idempotence: true     # Exactly-once guarantee
        max.in.flight.requests.per.connection: 5
        transactional.id: payment-service-${spring.application.instance_id}
```

### Test script

```bash
# Terminal 1: Produce 1000 payment transactions
for i in {1..1000}; do
  curl -X POST http://localhost:8080/payments/process \
    -d "{\"paymentId\":\"PAY-$i\",\"amount\":$((RANDOM%1000))+1}"
  sleep 0.1
done

# Terminal 2: Kill broker leader ở giữa (sau ~500 messages)
# Xác định leader: kafka-topics.sh --describe --topic order-created
docker kill kafka-broker-2   # kill broker đang là leader

# Terminal 3: Đếm messages ở consumer sau khi xong
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic payment-processed --from-beginning \
  --max-messages 99999 | wc -l
# Expected: 1000 (không hơn, không kém)
```

### So sánh

| REST/RPC retry (risk duplicate) | Kafka exactly-once (built-in) |
|---|---|
| Timeout → client retry → 2 payments được charge | `enable.idempotence=true` → 0 duplicate tự động |
| Idempotency key phải implement thủ công | Transactional producer cho multi-topic atomicity |
| Mỗi endpoint cần xử lý riêng | Kafka infrastructure đảm bảo, không cần app logic |
| Phức tạp khi có multi-step transaction | Audit trail đầy đủ qua offset |

---

## TEST CASE TC-9: Multi Consumer Group — Offset Độc lập
> *Consumer chậm không ảnh hưởng consumer nhanh*

**Scenario:** 3 consumer group cùng subscribe `order-created` với tốc độ xử lý khác nhau: payment (10ms), notification (100ms), analytics (500ms).

### Kịch bản

```bash
# Produce 10.000 orders
kafka-producer-perf-test.sh --topic order-created \
  --num-records 10000 --throughput 500 --record-size 1000 \
  --producer-props bootstrap.servers=localhost:9092

# Monitor 3 group cùng lúc
watch -n 2 'kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe --all-groups | grep order-created'

# Expected output (sau 1 phút):
# payment-group:      LAG=0     (đã xử lý hết)
# notification-group: LAG=100   (đang xử lý, hơi lag)
# analytics-group:    LAG=8000  (chậm nhất, lag lớn)

# Verify: payment LAG=0 không bị ảnh hưởng bởi analytics LAG=8000
```

### Kết quả mong đợi

| Consumer Group | Tốc độ xử lý | LAG sau 1 phút | Ảnh hưởng đến group khác |
|---|---|---|---|
| payment-group | 10ms/message | 0 (real-time) ✅ | Không |
| notification-group | 100ms/message | ~100 messages | Không |
| analytics-group | 500ms/message | ~8.000 messages | Không |

**REST fan-out so sánh:** REST gọi tuần tự: 10ms + 100ms + 500ms = 610ms/order. Gọi song song cũng phải chờ service chậm nhất (500ms). Kafka: Order Service chỉ mất ~2ms produce.

---

## Live Demo Script (10 phút)

| Phút | Test Case | Demo | Điểm nhấn |
|---|---|---|---|
| 1–2 | TC-7 | Inject delay vào Payment Service → Consumer lag tăng nhưng Producer chạy bình thường | "REST sẽ timeout ở đây. Kafka tiếp tục không bị block." |
| 3–4 | TC-2 | Thêm Payment Service 2, 3 → Kafka rebalance <5s, throughput tăng 3x | "Kafka auto rebalance trong 2 giây!" |
| 5–6 | TC-6 | Deploy Fraud Service mới → tự nhận message, 0 thay đổi Order Service | "Thêm service mới mà không sửa 1 dòng code." |
| 7–8 | TC-3 | Kill broker 1 → 0 message loss, leader election 3s | "Production incident — Kafka không mất message." |
| 9–10 | TC-4 | Reset offset → Fraud Service đọc lại 100% history | "Deploy service mới có thể bootstrap từ lịch sử." |

---

## Bảng Tổng hợp Metrics

| Chỉ số | Tool đo | Kafka ✅ | RabbitMQ | REST/RPC |
|---|---|---|---|---|
| Producer throughput | kafka-producer-perf-test | >500 MB/s | ~50 MB/s | N/A (HTTP bound) |
| Consumer throughput | kafka-consumer-perf-test | >600 MB/s | ~50 MB/s | N/A |
| E2E latency p99 | kafka-e2e-latency | <15ms @1M/s | <120ms @20k/s | <200ms @10k/s |
| Consumer lag (steady) | Kafka Exporter + Grafana | = 0 | = 0 | N/A |
| Message loss (broker fail) | Manual count | 0 (0%) | ~15% | 100% in-flight |
| Recovery time | Manual timing | <5s | ~30s | Manual |
| Fan-out cost (add consumer) | Code review | O(1) - 0 code change | O(N) routing | O(N) API calls |
| Rebalance time | Consumer group metric | <5s | Manual | N/A |
| Exactly-once duplicate rate | Custom counter | 0% với idempotence | Possible | Cần implement thủ công |
| Replay capability | Feature check | Native (offset reset) | Không có | Không có |

---

*Kafka MOM Test Plan · [kafka.apache.org](https://kafka.apache.org) · [openmessaging/benchmark](https://github.com/openmessaging/benchmark) · [grafana.com/dashboards/7589](https://grafana.com/dashboards/7589)*

---

## Cách chạy

### 1. Khởi động toàn bộ infrastructure

```bash
docker compose up -d
```

> Đợi ~60s cho tất cả services healthy. Truy cập Kafka UI: http://localhost:8888 · Grafana: http://localhost:3000 (admin/admin)

### 2. Chạy toàn bộ test cases

```bash
bash scripts/run-all-tests.sh
```

### 3. Chạy từng TC riêng lẻ

```bash
bash scripts/tc1-throughput.sh          # TC1: Throughput
bash scripts/tc2-scaling.sh             # TC2: Horizontal Scaling (interactive)
bash scripts/tc3-fault-tolerance.sh     # TC3: Kill broker kafka2
bash scripts/tc4-event-replay.sh        # TC4: Reset offset + replay
bash scripts/tc6-fanout.sh 500          # TC6: Fan-out (500 messages)
bash scripts/tc7-backpressure.sh        # TC7: Inject 500ms delay → lag tăng → self-heal
bash scripts/tc8-exactly-once.sh        # TC8: Kill broker + verify 0 duplicate
bash scripts/tc9-multi-group.sh 1000    # TC9: 3 groups, independent lag
```

### 4. Test control API (không cần restart)

| Mục đích | Lệnh |
|---|---|
| Gửi 5000 messages, rate tự do | `curl "http://localhost:8001/api/test/flood?count=5000&ratePerSec=-1"` |
| Gửi 100 messages/giây | `curl "http://localhost:8001/api/test/flood?count=1000&ratePerSec=100"` |
| Bật 500ms delay (payment) | `curl -X POST "http://localhost:8004/api/test/delay?ms=500"` |
| Tắt delay | `curl -X DELETE "http://localhost:8004/api/test/delay"` |
| Xem stats tất cả services | `curl http://localhost:800{2,3,4,5,6}/api/test/stats` |

### 5. Monitor consumer lag (Kafka CLI)

```bash
# Tất cả consumer groups
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 --describe --all-groups

# Một group cụ thể
docker exec kafka1 kafka-consumer-groups.sh \
  --bootstrap-server kafka1:29092 --group payment-service --describe
```

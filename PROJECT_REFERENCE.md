# demo-kafka — Project Reference

> Tài liệu này là nguồn tham chiếu chính khi implement thêm tính năng mới cho dự án.

---

## 1. Tổng quan kiến trúc

Dự án theo mô hình **Event-Driven Microservices** với Apache Kafka làm message broker.

```
POST /api/orders
      │
      ▼
┌─────────────────┐   publish event    ┌────────────┐
│  order-service  │ ─────────────────► │   Kafka    │
│  (Producer)     │   topic:           │  Broker    │
│  port: 8001     │   order-events     │  port:9092 │
└─────────────────┘                    └─────┬──────┘
                                             │ fanout (3 consumer groups)
                           ┌─────────────────┼──────────────────┐
                           ▼                 ▼                  ▼
               ┌───────────────────┐ ┌──────────────┐ ┌─────────────────┐
               │ inventory-service │ │notification- │ │ payment-service │
               │ (Consumer)        │ │service       │ │ (Consumer)      │
               │ port: 8002        │ │(Consumer)    │ │ port: 8004      │
               └───────────────────┘ │port: 8003    │ └─────────────────┘
                                     └──────────────┘
```

**Tất cả services** kết nối chung một MySQL database `demo-kafka` (port host: 3307).

---

## 2. Kafka Topic & Partitioning

| Thuộc tính | Giá trị |
|---|---|
| Topic name | `order-events` (config key: `app.kafka.order-topic`) |
| Partitions | 3 |
| Replicas | 1 |
| Serializer (producer) | `JsonSerializer` (Jackson 2) |
| Deserializer (consumer) | `JsonDeserializer` |
| Type header | Tắt (`spring.json.add.type.headers: false`) |
| Kafka key | `orderId` (UUID) → đảm bảo phân phối đều partition |
| Bootstrap server | `kafka:29092` (internal Docker network) / `localhost:9092` (host) |

### Producer tuning (order-service)
```yaml
batch.size: 16384
linger.ms: 5
buffer.memory: 33554432
compression.type: lz4
acks: 1
retries: 0
```

### Consumer tuning (inventory/notification/payment)
```yaml
auto-offset-reset: earliest
listener.concurrency: 3        # 1 thread per partition
spring.json.use.type.headers: false
spring.json.value.default.type: com.example.<service>.model.OrderEvent
```

---

## 3. Event Model — `OrderEvent`

Dùng chung ở cả producer lẫn 3 consumer (mỗi service có bản copy riêng trong package `model`).

```java
@Data @Builder @NoArgsConstructor @AllArgsConstructor
public class OrderEvent {
    private String orderId;   // UUID, dùng làm Kafka key
    private String skuCode;
    private int    quantity;
    private double price;
    private Long   timestamp; // System.currentTimeMillis()
}
```

> **Lưu ý:** Producer tắt type headers (`spring.json.add.type.headers: false`).  
> Consumer phải khai báo `spring.json.value.default.type` để deserialize đúng class.

---

## 4. Services

### 4.1 order-service (Producer) — port 8001

**Packages:** `config`, `controller`, `dto`, `entity`, `model`, `repository`, `service`

#### API Endpoints

| Method | Path | Mô tả |
|---|---|---|
| `POST` | `/api/orders` | Tạo order, lưu DB, publish `OrderEvent` lên Kafka |
| `GET`  | `/api/test/flood` | Gửi 10 000 event ngẫu nhiên để stress test |

#### Tạo Order — flow
1. Validate request (`skuCode`, `quantity > 0`, `price > 0`)
2. Build `OrderEntity` với `status = "CREATED"`, `orderId = UUID`
3. Lưu vào bảng `order_records`
4. Build `OrderEvent` từ entity đã save
5. `kafkaTemplate.send(orderTopic, orderId, event)` — key = orderId

#### DTO & Entity

```java
// CreateOrderRequest
String skuCode;
Integer quantity;
Double price;

// OrderEntity → bảng order_records
Long   id (PK, auto)
String orderId   (unique, length 64)
String skuCode   (length 64)
Integer quantity
Double price
String status    (length 32)  // "CREATED"
Long   createdAt              // epoch ms
```

#### Key classes
- `KafkaTopicConfig` — khai báo bean `NewTopic` (3 partition, 1 replica)
- `OrderProcessingService` — implements `OrderService`, chứa business logic
- `FloodTestController` — gửi 10 000 event, explicit `kafkaTemplate.flush()` ở cuối

---

### 4.2 inventory-service (Consumer) — port 8002

**Consumer group:** `inventory-service`

#### Xử lý khi nhận event
- Build `InventoryReservationEntity` với `status = "RESERVED"`
- Lưu vào bảng `inventory_reservations`

```java
// InventoryReservationEntity
Long   id (PK, auto)
String orderId   (length 64)
String skuCode   (length 64)
Integer quantity
String status    (length 32)  // "RESERVED"
Long   processedAt            // epoch ms
```

---

### 4.3 notification-service (Consumer) — port 8003

**Consumer group:** `notification-service`

#### Xử lý khi nhận event
- Build `NotificationEntity`, message mặc định: `"Order {orderId} processed for notification."`
- Lưu vào bảng `notification_logs`

```java
// NotificationEntity
Long   id (PK, auto)
String orderId   (length 64)
String message   (length 128)
String status    (length 32)  // "SENT"
Long   processedAt            // epoch ms
```

---

### 4.4 payment-service (Consumer) — port 8004

**Consumer group:** `payment-service`

#### Xử lý khi nhận event
- Build `PaymentTransactionEntity`, `amount = event.getPrice()`
- Lưu vào bảng `payment_transactions`

```java
// PaymentTransactionEntity
Long   id (PK, auto)
String orderId    (length 64)
Double amount                 // từ event.price
String status     (length 32) // "PAID"
Long   processedAt            // epoch ms
```

---

## 5. Consumer Pattern (dùng chung cho 3 services)

```java
@KafkaListener(topics = "${app.kafka.order-topic:order-events}")
public void onMessage(ConsumerRecord<String, OrderEvent> record) {
    OrderEvent event = record.value();
    if (event == null) {
        log.warn("Service {} nhận message null tại Partition: {}", serviceName, record.partition());
        return;
    }
    // ... build entity và save
    log.info("Service {} đã nhận order: {} trên Partition: {} tại Thread: {}",
        serviceName, event.getOrderId(), record.partition(), Thread.currentThread().getName());
}
```

**Lưu ý quan trọng:**
- Luôn null-check `event` trước khi xử lý
- Log cả `partition` và `Thread.currentThread().getName()` để debug concurrency
- `serviceName` lấy từ `@Value("${spring.application.name}")`

---

## 6. Database Schema tổng quan

| Bảng | Service | Mô tả |
|---|---|---|
| `order_records` | order-service | Lưu đơn hàng vừa tạo |
| `inventory_reservations` | inventory-service | Lưu reservation kho |
| `notification_logs` | notification-service | Log thông báo |
| `payment_transactions` | payment-service | Lưu giao dịch thanh toán |

- **Database:** `demo-kafka` (MySQL 8.0)
- **DDL:** `ddl-auto: update` (Hibernate tự sync schema)
- **JDBC URL pattern:** `jdbc:mysql://mysql:3306/demo-kafka?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC`

---

## 7. Tech Stack

| Layer | Công nghệ | Version |
|---|---|---|
| Runtime | Java | 17 |
| Framework | Spring Boot | 4.0.4 |
| Web | spring-boot-starter-webmvc | — |
| Persistence | spring-boot-starter-data-jpa + MySQL | — |
| Messaging | spring-boot-starter-kafka | — |
| JSON (Kafka) | jackson-databind | 2.18.2 |
| Boilerplate | Lombok | — |
| Database | MySQL | 8.0 |
| Kafka | Confluent cp-kafka | 7.4.0 |
| ZooKeeper | Confluent cp-zookeeper | 7.4.0 |
| Kafka UI | provectuslabs/kafka-ui | latest |

> **Lý do jackson-databind explicit 2.18.2:** Spring Boot 4.x web dùng Jackson 3,  
> nhưng Spring Kafka `JsonSerializer/JsonDeserializer` vẫn cần Jackson 2 (`com.fasterxml`).

---

## 8. Infrastructure (Docker Compose)

| Service | Image | Host Port |
|---|---|---|
| `mysql` | mysql:8.0 | 3307 |
| `order-service` | local build | 8001 |
| `inventory-service` | local build | 8002 |
| `notification-service` | local build | 8003 |
| `payment-service` | local build | 8004 |
| `zookeeper` | cp-zookeeper:7.4.0 | — |
| `kafka` | cp-kafka:7.4.0 | 9092 |
| `kafka-ui` | provectuslabs/kafka-ui | 8888 |

**Credentials MySQL:**
- root password: `123456`
- user: `demo` / password: `123456`

---

## 9. Conventions & Coding Rules

1. **Entity naming:** `<Domain>Entity`, table name explicit với `@Table(name = "...")`
2. **Lombok standard:** `@Data @Builder @NoArgsConstructor @AllArgsConstructor` trên mọi entity và model
3. **Service pattern:** Interface `XService` → impl class `XProcessingService` hoặc `XServiceImpl`
4. **Kafka consumer** luôn nhận `ConsumerRecord<String, OrderEvent>` (không phải `OrderEvent` trực tiếp) để lấy metadata partition/offset
5. **ID generation:** Business ID dùng `UUID.randomUUID()` (String), DB PK dùng `GenerationType.IDENTITY` (Long)
6. **Timestamp:** Lưu epoch milliseconds (`Long`), dùng `System.currentTimeMillis()`
7. **Config injection:** Luôn dùng `@Value("${app.kafka.order-topic:order-events}")` kèm default value
8. **Logging:** SLF4J `LoggerFactory.getLogger(Xxx.class)`, không dùng Lombok `@Slf4j` (injection trường hợp này là static init)

---

## 10. Checklist khi thêm Consumer Service mới

- [ ] Tạo module Maven mới (copy pom từ service có sẵn)
- [ ] Thêm `application.yaml`: đặt `spring.application.name`, `consumer.group-id` riêng, `spring.json.value.default.type` trỏ đúng class `OrderEvent` của service mới
- [ ] Copy / tạo `OrderEvent.java` trong package `model` của service mới (giữ nguyên fields)
- [ ] Tạo `OrderEventListener` theo **Consumer Pattern** ở mục 5
- [ ] Tạo Entity + Repository tương ứng
- [ ] Thêm service vào `docker-compose.yml` với port mới
- [ ] Thêm `Dockerfile.yml` cho service

---

## 11. Checklist khi thêm Event/Topic mới

- [ ] Định nghĩa Event model mới (package `model`)
- [ ] Thêm `NewTopic` bean vào `KafkaTopicConfig` ở producer service
- [ ] Thêm config key `app.kafka.<new-topic>` trong `application.yaml`
- [ ] Inject `@Value("${app.kafka.<new-topic>}")` tại nơi publish
- [ ] Tạo Listener mới ở consumer service với `@KafkaListener(topics = "${app.kafka.<new-topic>}")`
- [ ] Consumer: khai báo `spring.json.value.default.type` cho event mới hoặc bật type headers

---

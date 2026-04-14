package com.example.notification_service.listener;

import com.example.notification_service.entity.NotificationEntity;
import com.example.notification_service.model.OrderEvent;
import com.example.notification_service.model.PaymentEvent;
import com.example.notification_service.repository.NotificationRepository;
import com.example.notification_service.service.EmailNotificationService;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicLong;

@Service
@RequiredArgsConstructor
public class OrderEventListener {

	private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);
	private final NotificationRepository notificationRepository;
	private final EmailNotificationService emailNotificationService;

	private final AtomicLong consumerDelayMs;
	private final AtomicLong processedCount;

	@Value("${spring.application.name}")
	private String serviceName;

	@KafkaListener(topics = "${app.kafka.order-topic:order-events}")
	public void onOrderMessage(ConsumerRecord<String, OrderEvent> record) {
		OrderEvent event = record.value();
		if (event == null) {
			log.warn("Service {} nhận message null tại Partition: {}",
				serviceName, record.partition());
			return;
		}

		long delay = consumerDelayMs.get();
		if (delay > 0) {
			try {
				Thread.sleep(delay);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}

		NotificationEntity notification = NotificationEntity.builder()
			.orderId(event.getOrderId())
			.message(buildEmailTemplateMessage(event))
			.status("FAILED")
			.processedAt(System.currentTimeMillis())
			.build();
		try {
			emailNotificationService.sendOrderNotification(
				buildEmailSubject(event),
				notification.getMessage()
			);
			notification.setStatus("SENT");
		} catch (Exception ex) {
			log.error("Service {} gửi email thất bại cho order {}: {}",
				serviceName,
				event.getOrderId(),
				ex.getMessage()
			);
		}
		notificationRepository.save(notification);

		processedCount.incrementAndGet();

		log.info("Service {} đã nhận order: {} trên Partition: {} tại Thread: {} [delay={}ms]",
			serviceName,
			event.getOrderId(),
			record.partition(),
			Thread.currentThread().getName(),
			delay
		);
	}

	@KafkaListener(
		topics = "${app.kafka.payment-topic:payment-events}",
		properties = {"spring.json.value.default.type=com.example.notification_service.model.PaymentEvent"}
	)
	public void onPaymentMessage(ConsumerRecord<String, PaymentEvent> record) {
		PaymentEvent event = record.value();
		if (event == null) {
			log.warn("Service {} nhận payment message null tại Partition: {}",
				serviceName, record.partition());
			return;
		}

		NotificationEntity notification = NotificationEntity.builder()
			.orderId(event.getOrderId())
			.message(buildPaymentTemplateMessage(event))
			.status("FAILED")
			.processedAt(System.currentTimeMillis())
			.build();

		try {
			emailNotificationService.sendOrderNotification(
				buildPaymentSubject(event),
				notification.getMessage()
			);
			notification.setStatus("SENT");
		} catch (Exception ex) {
			log.error("Service {} gửi payment email thất bại cho order {}: {}",
				serviceName,
				event.getOrderId(),
				ex.getMessage()
			);
		}

		notificationRepository.save(notification);
		processedCount.incrementAndGet();
		log.info("Service {} đã nhận payment event order: {} status={} trên Partition: {}",
			serviceName,
			event.getOrderId(),
			event.getStatus(),
			record.partition()
		);
	}

	private String buildEmailTemplateMessage(OrderEvent event) {
		String action = event.getAction() == null ? "" : event.getAction().trim().toUpperCase();
		return switch (action) {
			case "CREATE" -> "Your order " + event.getOrderId() + " has been created.\n"
				+ "SKU: " + event.getSkuCode() + "\n"
				+ "Quantity: " + event.getQuantity() + "\n"
				+ "Price: " + event.getPrice();
			case "PLACE" -> "Your order " + event.getOrderId() + " has been placed successfully.\n"
				+ "SKU: " + event.getSkuCode() + "\n"
				+ "Quantity: " + event.getQuantity() + "\n"
				+ "Price: " + event.getPrice();
			case "DELETE" -> "Your order " + event.getOrderId() + " has been deleted.";
			default -> "Order update received for " + event.getOrderId() + ".";
		};
	}

	private String buildEmailSubject(OrderEvent event) {
		String action = event.getAction() == null ? "" : event.getAction().trim().toUpperCase();
		return switch (action) {
			case "CREATE" -> "[Order Created] " + event.getOrderId();
			case "PLACE" -> "[Order Placed] " + event.getOrderId();
			case "DELETE" -> "[Order Deleted] " + event.getOrderId();
			default -> "[Order Updated] " + event.getOrderId();
		};
	}

	private String buildPaymentTemplateMessage(PaymentEvent event) {
		String status = event.getStatus() == null ? "UNKNOWN" : event.getStatus().trim().toUpperCase();
		if ("PAID".equals(status)) {
			return "Payment successful for order " + event.getOrderId() + ".\n"
				+ "Amount: " + event.getAmount();
		}
		return "Payment failed for order " + event.getOrderId() + ".\n"
			+ "Amount: " + event.getAmount() + "\n"
			+ "Reason: " + (event.getReason() == null ? "N/A" : event.getReason());
	}

	private String buildPaymentSubject(PaymentEvent event) {
		String status = event.getStatus() == null ? "UNKNOWN" : event.getStatus().trim().toUpperCase();
		return switch (status) {
			case "PAID" -> "[Payment Success] " + event.getOrderId();
			case "FAILED" -> "[Payment Failed] " + event.getOrderId();
			default -> "[Payment Update] " + event.getOrderId();
		};
	}
}


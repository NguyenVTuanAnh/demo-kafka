package com.example.notification_service.listener;

import com.example.notification_service.entity.NotificationEntity;
import com.example.notification_service.model.OrderEvent;
import com.example.notification_service.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Service
@RequiredArgsConstructor
public class OrderEventListener {

	private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);
	private final NotificationRepository notificationRepository;

	@Value("${spring.application.name}")
	private String serviceName;

	@KafkaListener(topics = "${app.kafka.order-topic:order-events}")
	public void onMessage(ConsumerRecord<String, OrderEvent> record) {
		OrderEvent event = record.value();
		if (event == null) {
			log.warn("Service {} nhận message null tại Partition: {}",
				serviceName, record.partition());
			return;
		}

		NotificationEntity notification = NotificationEntity.builder()
			.orderId(event.getOrderId())
			.message("Order " + event.getOrderId() + " processed for notification.")
			.status("SENT")
			.processedAt(System.currentTimeMillis())
			.build();
		notificationRepository.save(notification);

		log.info("Service {} đã nhận order: {} trên Partition: {} tại Thread: {}",
			serviceName,
			event.getOrderId(),
			record.partition(),
			Thread.currentThread().getName()
		);
	}
}


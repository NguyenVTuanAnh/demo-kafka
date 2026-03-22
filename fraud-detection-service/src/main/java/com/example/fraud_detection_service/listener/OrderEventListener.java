package com.example.fraud_detection_service.listener;

import com.example.fraud_detection_service.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

/**
 * TC6 Fan-out: fraud-detection-service subscribes to order-events with its own
 * consumer group (fraud-detection-group). No code change needed in order-service.
 * Messages are only processed in-memory — no DB writes.
 */
@Service
@RequiredArgsConstructor
public class OrderEventListener {

	private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

	private final AtomicLong consumerDelayMs;
	private final AtomicLong processedCount;

	@Value("${spring.application.name}")
	private String serviceName;

	@KafkaListener(
		topics = "${app.kafka.order-topic:order-events}",
		groupId = "${spring.kafka.consumer.group-id:fraud-detection-group}"
	)
	public void onMessage(ConsumerRecord<String, OrderEvent> record) {
		OrderEvent event = record.value();
		if (event == null) {
			log.warn("[{}] Received null event on Partition: {}", serviceName, record.partition());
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

		// TC6: In-memory fraud check simulation — no DB.
		boolean suspiciousFraud = event.getPrice() > 9000.0 && event.getQuantity() > 15;
		processedCount.incrementAndGet();

		log.info("[{}] orderId={} price={} qty={} fraud={} partition={} thread={}",
			serviceName,
			event.getOrderId(),
			event.getPrice(),
			event.getQuantity(),
			suspiciousFraud ? "FLAGGED" : "OK",
			record.partition(),
			Thread.currentThread().getName()
		);
	}
}

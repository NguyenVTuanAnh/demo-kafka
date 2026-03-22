package com.example.analytics_service.listener;

import com.example.analytics_service.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

/**
 * TC9 Multi Consumer Group: analytics-service is deliberately slow (default 500ms delay)
 * to demonstrate that its lag does NOT affect faster consumer groups (payment, notification).
 * No DB writes — purely in-memory.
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
		groupId = "${spring.kafka.consumer.group-id:analytics-group}"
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
				// TC9: Intentionally slow — simulates heavy analytics computation.
				Thread.sleep(delay);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}

		processedCount.incrementAndGet();

		log.info("[{}] Processed orderId={} totalRevenue={} partition={} thread={} [delay={}ms]",
			serviceName,
			event.getOrderId(),
			event.getPrice() * event.getQuantity(),
			record.partition(),
			Thread.currentThread().getName(),
			delay
		);
	}
}

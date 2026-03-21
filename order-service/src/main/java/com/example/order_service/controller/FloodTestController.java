package com.example.order_service.controller;

import com.example.order_service.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class FloodTestController {

	private final KafkaTemplate<String, Object> kafkaTemplate;

	@Value("${app.kafka.order-topic:order-events}")
	private String orderTopic;

	@GetMapping("/flood")
	public String flood() {
		final int totalMessages = 10000;

		long startNanos = System.nanoTime();

		for (int i = 0; i < totalMessages; i++) {
			// Key must be random per message to test partition distribution.
			String orderId = UUID.randomUUID().toString();
			String skuCode = "SKU-" + ThreadLocalRandom.current().nextInt(1, 500);
			int quantity = ThreadLocalRandom.current().nextInt(1, 20);
			double price = ThreadLocalRandom.current().nextDouble(100.0, 10_000.0);
			long timestamp = System.currentTimeMillis();

			OrderEvent event = OrderEvent.builder()
				.orderId(orderId)
				.skuCode(skuCode)
				.quantity(quantity)
				.price(price)
				.timestamp(timestamp)
				.build();

			// Use orderId as the Kafka key for stable partition mapping.
			kafkaTemplate.send(orderTopic, orderId, event);
		}

		// Ensure all buffered records are sent before returning.
		kafkaTemplate.flush();

		long elapsedMs = (System.nanoTime() - startNanos) / 1000000;
		return "Sent " + totalMessages + " OrderEvent messages to topic '" + orderTopic + "' in " + elapsedMs + " ms";
	}
}


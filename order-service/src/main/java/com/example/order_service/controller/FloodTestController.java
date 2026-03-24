package com.example.order_service.controller;

import com.example.order_service.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestTemplate;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Test controller for TC1 (Throughput), TC7 (Backpressure), TC8 (Exactly-once).
 * Supports configurable count + rate to simulate different load scenarios.
 */
@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class FloodTestController {

	private final KafkaTemplate<String, Object> kafkaTemplate;

	@Value("${app.kafka.order-topic:order-events}")
	private String orderTopic;

	/** Total messages sent since last reset. */
	private final AtomicLong totalProduced = new AtomicLong(0);

	/**
	 * TC1 / TC7 / TC8 — Flood test with configurable count and rate.
	 *
	 * @param count      number of messages to send (default 10000)
	 * @param ratePerSec messages per second; -1 = unlimited (default -1)
	 */
	@GetMapping("/flood")
	public Map<String, Object> flood(
			@RequestParam(defaultValue = "10000") int count,
			@RequestParam(defaultValue = "-1") int ratePerSec) {

		long startNanos = System.nanoTime();

		// If rate limited, calculate sleep interval between messages.
		long sleepMicros = (ratePerSec > 0) ? (1_000_000L / ratePerSec) : 0;

		for (int i = 0; i < count; i++) {
			String orderId = UUID.randomUUID().toString();
			OrderEvent event = OrderEvent.builder()
				.orderId(orderId)
				.skuCode("SKU-" + ThreadLocalRandom.current().nextInt(1, 500))
				.quantity(ThreadLocalRandom.current().nextInt(1, 20))
				.price(ThreadLocalRandom.current().nextDouble(100.0, 10_000.0))
				.timestamp(System.currentTimeMillis())
				.build();

			kafkaTemplate.send(orderTopic, orderId, event);
			totalProduced.incrementAndGet();

			if (sleepMicros > 0) {
				try {
					Thread.sleep(sleepMicros / 1000, (int) ((sleepMicros % 1000) * 1000));
				} catch (InterruptedException e) {
					Thread.currentThread().interrupt();
					break;
				}
			}
		}

		kafkaTemplate.flush();
		long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;

		return Map.of(
			"message", "Flood complete",
			"topic", orderTopic,
			"sentInThisCall", count,
			"totalProducedAllTime", totalProduced.get(),
			"elapsedMs", elapsedMs,
			"throughputMsgPerSec", count * 1000L / Math.max(elapsedMs, 1)
		);
	}

	/** GET /api/test/status — real-time produced count (TC7 monitoring). */
	@GetMapping("/status")
	public Map<String, Object> status() {
		return Map.of(
			"topic", orderTopic,
			"totalProduced", totalProduced.get()
		);
	}

	/** DELETE /api/test/status — reset the counter. */
	@DeleteMapping("/status")
	public Map<String, Object> resetStatus() {
		long prev = totalProduced.getAndSet(0);
		return Map.of("reset", true, "previousTotal", prev);
	}

	private final RestTemplate restTemplate = new RestTemplate();

	@GetMapping("/sync-flood")
	public Map<String, Object> syncFlood(
			@RequestParam(defaultValue = "1000") int count) {

		long startNanos = System.nanoTime();

		String[] endpoints = {
			"http://payment-service:8080/api/test/sync-receive",
			"http://inventory-service:8080/api/test/sync-receive",
			"http://notification-service:8080/api/test/sync-receive",
			"http://fraud-detection-service:8080/api/test/sync-receive",
			"http://analytics-service:8080/api/test/sync-receive"
		};

		for (int i = 0; i < count; i++) {
			totalProduced.incrementAndGet();
			for (String url : endpoints) {
				try {
					restTemplate.postForObject(url, null, Map.class);
				} catch (Exception e) {
					// Ignore errors to keep test running
				}
			}
		}

		long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000;

		return Map.of(
			"message", "Sync Flood complete",
			"sentInThisCall", count,
			"elapsedMs", elapsedMs,
			"throughputMsgPerSec", count * 1000L / Math.max(elapsedMs, 1)
		);
	}
}


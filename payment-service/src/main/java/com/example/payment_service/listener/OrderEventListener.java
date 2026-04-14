package com.example.payment_service.listener;

import com.example.payment_service.entity.PaymentTransactionEntity;
import com.example.payment_service.model.OrderEvent;
import com.example.payment_service.model.PaymentEvent;
import com.example.payment_service.repository.PaymentTransactionRepository;
import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;

@Service
@RequiredArgsConstructor
public class OrderEventListener {

	private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);
	private final PaymentTransactionRepository paymentTransactionRepository;
	private final KafkaTemplate<String, Object> kafkaTemplate;

	/** Injected from TestConfig — controls TC7 backpressure simulation delay. */
	private final AtomicLong consumerDelayMs;

	/** Injected from TestConfig — in-memory counter for TC9 stats. */
	private final AtomicLong processedCount;

	@Value("${spring.application.name}")
	private String serviceName;

	@Value("${app.kafka.payment-topic:payment-events}")
	private String paymentTopic;

	@Value("${app.payment.success-rate:80}")
	private int successRate;

	@KafkaListener(topics = "${app.kafka.order-topic:order-events}")
	public void onMessage(ConsumerRecord<String, OrderEvent> record) {
		OrderEvent event = record.value();
		if (event == null) {
			log.warn("Service {} nhận message null tại Partition: {}",
				serviceName, record.partition());
			return;
		}

		// TC7 Backpressure: simulate slow consumer via configurable sleep.
		long delay = consumerDelayMs.get();
		if (delay > 0) {
			try {
				Thread.sleep(delay);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}

		boolean paymentSuccess = isPaymentSuccessful();
		String paymentStatus = paymentSuccess ? "PAID" : "FAILED";
		String failureReason = paymentSuccess ? null : "Insufficient balance (simulated)";

		PaymentTransactionEntity transaction = PaymentTransactionEntity.builder()
			.orderId(event.getOrderId())
			.amount(event.getPrice())
			.status(paymentStatus)
			.processedAt(System.currentTimeMillis())
			.build();
		paymentTransactionRepository.save(transaction);

		PaymentEvent paymentEvent = PaymentEvent.builder()
			.orderId(event.getOrderId())
			.amount(event.getPrice())
			.status(paymentStatus)
			.reason(failureReason)
			.timestamp(System.currentTimeMillis())
			.build();
		kafkaTemplate.send(paymentTopic, event.getOrderId(), paymentEvent);

		processedCount.incrementAndGet();

		log.info("Service {} processed order {} paymentStatus={} and published to topic {} on partition {} [delay={}ms]",
			serviceName,
			event.getOrderId(),
			paymentStatus,
			paymentTopic,
			record.partition(),
			delay
		);
	}

	private boolean isPaymentSuccessful() {
		int normalizedRate = Math.max(0, Math.min(successRate, 100));
		return ThreadLocalRandom.current().nextInt(100) < normalizedRate;
	}
}


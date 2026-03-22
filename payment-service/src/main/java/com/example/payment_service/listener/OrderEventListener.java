package com.example.payment_service.listener;

import com.example.payment_service.entity.PaymentTransactionEntity;
import com.example.payment_service.model.OrderEvent;
import com.example.payment_service.repository.PaymentTransactionRepository;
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
	private final PaymentTransactionRepository paymentTransactionRepository;

	/** Injected from TestConfig — controls TC7 backpressure simulation delay. */
	private final AtomicLong consumerDelayMs;

	/** Injected from TestConfig — in-memory counter for TC9 stats. */
	private final AtomicLong processedCount;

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

		// TC7 Backpressure: simulate slow consumer via configurable sleep.
		long delay = consumerDelayMs.get();
		if (delay > 0) {
			try {
				Thread.sleep(delay);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		}

		PaymentTransactionEntity transaction = PaymentTransactionEntity.builder()
			.orderId(event.getOrderId())
			.amount(event.getPrice())
			.status("PAID")
			.processedAt(System.currentTimeMillis())
			.build();
		paymentTransactionRepository.save(transaction);

		processedCount.incrementAndGet();

		log.info("Service {} đã nhận order: {} trên Partition: {} tại Thread: {} [delay={}ms]",
			serviceName,
			event.getOrderId(),
			record.partition(),
			Thread.currentThread().getName(),
			delay
		);
	}
}


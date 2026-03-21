package com.example.order_service.service.impl;

import com.example.order_service.dto.CreateOrderRequest;
import com.example.order_service.entity.OrderEntity;
import com.example.order_service.model.OrderEvent;
import com.example.order_service.repository.OrderRepository;
import com.example.order_service.service.OrderService;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
@RequiredArgsConstructor
public class OrderProcessingService implements OrderService {

	private final OrderRepository orderRepository;
	private final KafkaTemplate<String, Object> kafkaTemplate;

	@Value("${app.kafka.order-topic:order-events}")
	private String orderTopic;

	@Override
	@Transactional
	public OrderEntity createOrder(CreateOrderRequest request) {
		long now = System.currentTimeMillis();
		String orderId = UUID.randomUUID().toString();

		OrderEntity order = OrderEntity.builder()
			.orderId(orderId)
			.skuCode(request.getSkuCode())
			.quantity(request.getQuantity())
			.price(request.getPrice())
			.status("CREATED")
			.createdAt(now)
			.build();

		OrderEntity saved = orderRepository.save(order);

		OrderEvent event = OrderEvent.builder()
			.orderId(saved.getOrderId())
			.skuCode(saved.getSkuCode())
			.quantity(saved.getQuantity())
			.price(saved.getPrice())
			.timestamp(now)
			.build();

		kafkaTemplate.send(orderTopic, saved.getOrderId(), event);
		return saved;
	}
}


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

import java.util.List;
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
	public OrderEntity addOrder(CreateOrderRequest request) {
		long now = System.currentTimeMillis();
		String orderId = UUID.randomUUID().toString();

		OrderEntity order = OrderEntity.builder()
			.orderId(orderId)
			.skuCode(request.getSkuCode())
			.quantity(request.getQuantity())
			.price(request.getPrice())
			.status("ADDED")
			.createdAt(now)
			.build();

		OrderEntity saved = orderRepository.save(order);
		publishOrderEvent(saved, now, "CREATE");
		return saved;
	}

	//update
	@Override
	@Transactional
	public OrderEntity placeOrder(CreateOrderRequest request) {
		long now = System.currentTimeMillis();
		String orderId = UUID.randomUUID().toString();

		OrderEntity order = OrderEntity.builder()
			.orderId(orderId)
			.skuCode(request.getSkuCode())
			.quantity(request.getQuantity())
			.price(request.getPrice())
			.status("PLACED")
			.createdAt(now)
			.build();

		OrderEntity saved = orderRepository.save(order);
		publishOrderEvent(saved, now, "PLACE");
		return saved;
	}

	@Override
	@Transactional
	public OrderEntity updateOrder(Long id, CreateOrderRequest request) {
		OrderEntity order = orderRepository.findById(id)
			.orElseThrow(() -> new IllegalArgumentException("Order not found: " + id));
		order.setSkuCode(request.getSkuCode());
		order.setQuantity(request.getQuantity());
		order.setPrice(request.getPrice());
		return orderRepository.save(order);
	}

	@Override
	@Transactional
	public String deleteOrder(Long id) {
		OrderEntity order = orderRepository.findById(id)
			.orElseThrow(() -> new IllegalArgumentException("Order not found: " + id));
		orderRepository.delete(order);
		publishOrderEvent(order, System.currentTimeMillis(), "DELETE");
		return order.getOrderId();
	}

	@Override
	@Transactional(readOnly = true)
	public List<OrderEntity> getAllOrders() {
		return orderRepository.findAll();
	}

	private void publishOrderEvent(OrderEntity saved, long timestamp, String action) {
		OrderEvent event = OrderEvent.builder()
			.orderId(saved.getOrderId())
			.skuCode(saved.getSkuCode())
			.quantity(saved.getQuantity())
			.price(saved.getPrice())
			.action(action)
			.timestamp(timestamp)
			.build();

		kafkaTemplate.send(orderTopic, saved.getOrderId(), event);
	}
}


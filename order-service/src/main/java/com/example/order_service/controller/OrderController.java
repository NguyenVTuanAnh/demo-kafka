package com.example.order_service.controller;

import com.example.order_service.dto.CreateOrderRequest;
import com.example.order_service.entity.OrderEntity;
import com.example.order_service.service.OrderService;
import com.example.order_service.service.impl.OrderProcessingService;

import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

	private final OrderService orderService;

	@PostMapping
	public ResponseEntity<Map<String, Object>> createOrder(@RequestBody CreateOrderRequest request) {
		if (request.getSkuCode() == null || request.getSkuCode().isBlank()
			|| request.getQuantity() == null || request.getQuantity() <= 0
			|| request.getPrice() == null || request.getPrice() <= 0) {
			return ResponseEntity.badRequest().body(Map.of(
				"message", 
				"Invalid payload. skuCode, quantity > 0 and price > 0 are required."
			));
		}

		OrderEntity saved = orderService.createOrder(request);
		return ResponseEntity.ok(Map.of(
			"message", "Order created and event published",
			"orderId", saved.getOrderId(),
			"status", saved.getStatus()
		));
	}
}


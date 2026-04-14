package com.example.order_service.controller;

import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.bind.annotation.PathVariable;

import com.example.order_service.dto.CreateOrderRequest;
import com.example.order_service.entity.OrderEntity;
import com.example.order_service.service.OrderService;

import lombok.RequiredArgsConstructor;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

	private final OrderService orderService;

	private boolean isInvalid(CreateOrderRequest request) {
		return request.getSkuCode() == null || request.getSkuCode().isBlank()
			|| request.getQuantity() == null || request.getQuantity() <= 0
			|| request.getPrice() == null || request.getPrice() <= 0;
	}

	@PostMapping
	public ResponseEntity<Map<String, Object>> addOrder(@RequestBody CreateOrderRequest request) {
		if (isInvalid(request)) {
			return ResponseEntity.badRequest().body(Map.of(
				"message",
				"Invalid payload. skuCode, quantity > 0 and price > 0 are required."
			));
		}

		OrderEntity saved = orderService.addOrder(request);
		return ResponseEntity.ok(Map.of(
			"message", "Order added and event published",
			"orderId", saved.getOrderId(),
			"status", saved.getStatus()
		));
	}

	@PostMapping("/place")
	public ResponseEntity<Map<String, Object>> placeOrder(@RequestBody CreateOrderRequest request) {
		if (isInvalid(request)) {
			return ResponseEntity.badRequest().body(Map.of(
				"message",
				"Invalid payload. skuCode, quantity > 0 and price > 0 are required."
			));
		}

		OrderEntity saved = orderService.placeOrder(request);
		return ResponseEntity.ok(Map.of(
			"message", "Order placed and event published",
			"orderId", saved.getOrderId(),
			"status", saved.getStatus()
		));
	}

	@PutMapping("/{id}")
	public ResponseEntity<Map<String, Object>> updateOrder(@PathVariable Long id, @RequestBody CreateOrderRequest request) {
		if (isInvalid(request)) {
			return ResponseEntity.badRequest().body(Map.of(
				"message",
				"Invalid payload. skuCode, quantity > 0 and price > 0 are required."
			));
		}
		try {
			OrderEntity updated = orderService.updateOrder(id, request);
			return ResponseEntity.ok(Map.of(
				"message", "Order updated",
				"orderId", updated.getOrderId(),
				"status", updated.getStatus()
			));
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(Map.of("message", e.getMessage()));
		}
	}

	@DeleteMapping("/{id}")
	public ResponseEntity<Map<String, Object>> deleteOrder(@PathVariable Long id) {
		try {
			String orderId = orderService.deleteOrder(id);
			return ResponseEntity.ok(Map.of(
				"message", "Order deleted and event published",
				"orderId", orderId
			));
		} catch (IllegalArgumentException e) {
			return ResponseEntity.badRequest().body(Map.of("message", e.getMessage()));
		}
	}

	@GetMapping
	public ResponseEntity<Map<String, Object>> getAllOrders() {
		return ResponseEntity.ok(Map.of(
			"message", "Fetched order list",
			"data", orderService.getAllOrders()
		));
	}
}


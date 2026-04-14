package com.example.notification_service.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {
	private String orderId;
	private String skuCode;
	private int quantity;
	private double price;
	private String action;
	private Long timestamp;
}


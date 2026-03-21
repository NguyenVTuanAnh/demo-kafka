package com.example.order_service.dto;

import lombok.Data;

@Data
public class CreateOrderRequest {
	private String skuCode;
	private Integer quantity;
	private Double price;
}


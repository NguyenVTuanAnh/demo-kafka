package com.example.notification_service.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEvent {
	private String orderId;
	private Double amount;
	private String status;
	private String reason;
	private Long timestamp;
}

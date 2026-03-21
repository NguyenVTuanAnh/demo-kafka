package com.example.inventory_service.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Entity
@Table(name = "inventory_reservations")
public class InventoryReservationEntity {

	@Id
	@GeneratedValue(strategy = GenerationType.IDENTITY)
	private Long id;

	@Column(name = "order_id", nullable = false, length = 64)
	private String orderId;

	@Column(name = "sku_code", nullable = false, length = 64)
	private String skuCode;

	@Column(nullable = false)
	private Integer quantity;

	@Column(nullable = false, length = 32)
	private String status;

	@Column(name = "processed_at", nullable = false)
	private Long processedAt;
}


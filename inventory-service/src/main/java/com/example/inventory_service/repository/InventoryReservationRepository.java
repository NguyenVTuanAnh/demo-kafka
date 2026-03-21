package com.example.inventory_service.repository;

import com.example.inventory_service.entity.InventoryReservationEntity;
import org.springframework.data.jpa.repository.JpaRepository;

public interface InventoryReservationRepository extends JpaRepository<InventoryReservationEntity, Long> {
}


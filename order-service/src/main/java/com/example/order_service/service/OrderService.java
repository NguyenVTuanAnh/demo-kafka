package com.example.order_service.service;

import com.example.order_service.dto.CreateOrderRequest;
import com.example.order_service.entity.OrderEntity;

import java.util.List;

public interface OrderService {

    OrderEntity addOrder(CreateOrderRequest request);

    OrderEntity placeOrder(CreateOrderRequest request);

    OrderEntity updateOrder(Long id, CreateOrderRequest request);

    String deleteOrder(Long id);

    List<OrderEntity> getAllOrders();
}

package com.example.fraud_detection_service.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.atomic.AtomicLong;

@Configuration
public class TestConfig {

    @Bean
    public AtomicLong consumerDelayMs() {
        return new AtomicLong(0);
    }

    @Bean
    public AtomicLong processedCount() {
        return new AtomicLong(0);
    }
}

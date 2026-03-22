package com.example.payment_service.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Shared in-memory state beans for test control.
 * TC7 (Backpressure): delayMs can be set via /api/test/delay
 * TC9 (Multi Consumer Group): processedCount tracks messages handled
 */
@Configuration
public class TestConfig {

    /** Simulated processing delay in milliseconds (0 = no delay). */
    @Bean
    public AtomicLong consumerDelayMs() {
        return new AtomicLong(0);
    }

    /** Total messages processed by this consumer since startup. */
    @Bean
    public AtomicLong processedCount() {
        return new AtomicLong(0);
    }
}

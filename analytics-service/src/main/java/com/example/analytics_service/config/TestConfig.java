package com.example.analytics_service.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.atomic.AtomicLong;

@Configuration
public class TestConfig {

    /**
     * Default delay comes from env var CONSUMER_DELAY_MS (default 500ms).
     * TC9: analytics-service is intentionally slow to demonstrate
     * independent consumer group lag without affecting other groups.
     */
    @Bean
    public AtomicLong consumerDelayMs(
            @Value("${app.consumer.delay-ms:500}") long defaultDelayMs) {
        return new AtomicLong(defaultDelayMs);
    }

    @Bean
    public AtomicLong processedCount() {
        return new AtomicLong(0);
    }
}

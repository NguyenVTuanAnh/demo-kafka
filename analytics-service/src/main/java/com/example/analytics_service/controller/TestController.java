package com.example.analytics_service.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * TC9 slow consumer stats. Shows that analytics-group lags far behind
 * payment-group (fast) — demonstrating independent offset per consumer group.
 */
@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class TestController {

    private final AtomicLong consumerDelayMs;
    private final AtomicLong processedCount;

    @PostMapping("/delay")
    public Map<String, Object> setDelay(@RequestParam(defaultValue = "500") long ms) {
        long prev = consumerDelayMs.getAndSet(ms);
        return Map.of("service", "analytics-service", "delayMs", ms, "previousDelayMs", prev);
    }

    @DeleteMapping("/delay")
    public Map<String, Object> removeDelay() {
        long prev = consumerDelayMs.getAndSet(0);
        return Map.of("service", "analytics-service", "delayMs", 0, "previousDelayMs", prev);
    }

    /** TC9 — compare this count vs payment-service to see lag difference. */
    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return Map.of(
            "service", "analytics-service",
            "group", "analytics-group",
            "processedCount", processedCount.get(),
            "currentDelayMs", consumerDelayMs.get()
        );
    }

    @PostMapping("/sync-receive")
    public Map<String, Object> syncReceive() throws InterruptedException {
        processedCount.incrementAndGet();
        long delay = consumerDelayMs.get();
        if (delay > 0) {
            Thread.sleep(delay);
        }
        return Map.of("status", "ok");
    }
}

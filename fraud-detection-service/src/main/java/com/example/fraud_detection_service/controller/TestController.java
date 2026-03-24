package com.example.fraud_detection_service.controller;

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
 * TC6 Fan-out stats endpoint. Verify that fraud-detection-service
 * received the same messages as other consumer groups.
 */
@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class TestController {

    private final AtomicLong consumerDelayMs;
    private final AtomicLong processedCount;

    @PostMapping("/delay")
    public Map<String, Object> setDelay(@RequestParam(defaultValue = "0") long ms) {
        long prev = consumerDelayMs.getAndSet(ms);
        return Map.of("service", "fraud-detection-service", "delayMs", ms, "previousDelayMs", prev);
    }

    @DeleteMapping("/delay")
    public Map<String, Object> removeDelay() {
        long prev = consumerDelayMs.getAndSet(0);
        return Map.of("service", "fraud-detection-service", "delayMs", 0, "previousDelayMs", prev);
    }

    /** TC6 — verify this service received same messages as other groups. */
    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return Map.of(
            "service", "fraud-detection-service",
            "group", "fraud-detection-group",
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

package com.example.payment_service.controller;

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
 * Test control endpoints for TC7 (Backpressure) and TC9 (Multi Consumer Group).
 *
 * POST  /api/test/delay?ms=N  → inject N ms delay per message
 * DELETE /api/test/delay       → remove delay
 * GET   /api/test/stats        → { processedCount, delayMs }
 */
@RestController
@RequestMapping("/api/test")
@RequiredArgsConstructor
public class TestController {

    private final AtomicLong consumerDelayMs;
    private final AtomicLong processedCount;

    /** TC7 — Inject processing delay to simulate slow consumer (backpressure). */
    @PostMapping("/delay")
    public Map<String, Object> setDelay(@RequestParam(defaultValue = "500") long ms) {
        long prev = consumerDelayMs.getAndSet(ms);
        return Map.of(
            "service", "payment-service",
            "delayMs", ms,
            "previousDelayMs", prev,
            "message", "Delay set. Consumer will sleep " + ms + "ms per message."
        );
    }

    /** TC7 — Remove delay: consumer processes at full speed again. */
    @DeleteMapping("/delay")
    public Map<String, Object> removeDelay() {
        long prev = consumerDelayMs.getAndSet(0);
        return Map.of(
            "service", "payment-service",
            "delayMs", 0,
            "previousDelayMs", prev,
            "message", "Delay removed."
        );
    }

    /** TC7 / TC9 — Real-time stats without touching DB. */
    @GetMapping("/stats")
    public Map<String, Object> stats() {
        return Map.of(
            "service", "payment-service",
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

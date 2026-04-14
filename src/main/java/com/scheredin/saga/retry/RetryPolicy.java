package com.scheredin.saga.retry;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

public class RetryPolicy {

    private final int maxAttempts;
    private final Duration baseDelay;
    private final double jitterFactor;

    public RetryPolicy(int maxAttempts, Duration baseDelay, double jitterFactor) {
        if (maxAttempts < 1) throw new IllegalArgumentException("maxAttempts must be >= 1");
        if (jitterFactor < 0 || jitterFactor > 1) throw new IllegalArgumentException("jitterFactor must be in [0, 1]");
        this.maxAttempts = maxAttempts;
        this.baseDelay = baseDelay;
        this.jitterFactor = jitterFactor;
    }

    public static RetryPolicy defaultPolicy() {
        return new RetryPolicy(3, Duration.ofMillis(100), 0.2);
    }

    public static RetryPolicy noRetry() {
        return new RetryPolicy(1, Duration.ZERO, 0);
    }

    public <T> T execute(RetryableAction<T> action) throws Exception {
        Exception lastException = null;
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                return action.run();
            } catch (Exception e) {
                lastException = e;
                if (attempt < maxAttempts) {
                    sleep(calculateDelay(attempt));
                }
            }
        }
        throw lastException;
    }

    public void executeVoid(RetryableVoidAction action) throws Exception {
        execute(() -> { action.run(); return null; });
    }

    long calculateDelay(int attempt) {
        long exponentialDelay = baseDelay.toMillis() * (1L << (attempt - 1));
        if (jitterFactor == 0) return exponentialDelay;
        long jitterRange = (long) (exponentialDelay * jitterFactor);
        long jitter = ThreadLocalRandom.current().nextLong(-jitterRange, jitterRange + 1);
        return Math.max(0, exponentialDelay + jitter);
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Retry interrupted", e);
        }
    }

    @FunctionalInterface
    public interface RetryableAction<T> {
        T run() throws Exception;
    }

    @FunctionalInterface
    public interface RetryableVoidAction {
        void run() throws Exception;
    }
}

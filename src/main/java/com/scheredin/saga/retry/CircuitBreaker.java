package com.scheredin.saga.retry;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

public class CircuitBreaker {

    public enum State { CLOSED, OPEN, HALF_OPEN }

    private final int failureThreshold;
    private final Duration resetTimeout;
    private final int halfOpenPermits;

    private final AtomicReference<State> state = new AtomicReference<>(State.CLOSED);
    private final AtomicInteger failureCount = new AtomicInteger(0);
    private final AtomicInteger halfOpenAttempts = new AtomicInteger(0);
    private volatile Instant lastFailureTime = Instant.MIN;
    private final ReentrantLock stateTransitionLock = new ReentrantLock();

    public CircuitBreaker(int failureThreshold, Duration resetTimeout, int halfOpenPermits) {
        this.failureThreshold = failureThreshold;
        this.resetTimeout = resetTimeout;
        this.halfOpenPermits = halfOpenPermits;
    }

    public static CircuitBreaker defaultBreaker() {
        return new CircuitBreaker(5, Duration.ofSeconds(30), 1);
    }

    public <T> T execute(RetryPolicy.RetryableAction<T> action) throws Exception {
        if (!tryAcquire()) {
            throw new CircuitOpenException("Circuit breaker is open, step execution rejected");
        }
        try {
            T result = action.run();
            onSuccess();
            return result;
        } catch (Exception e) {
            onFailure();
            throw e;
        }
    }

    private boolean tryAcquire() {
        State current = state.get();
        if (current == State.CLOSED) return true;

        if (current == State.OPEN) {
            if (Instant.now().isAfter(lastFailureTime.plus(resetTimeout))) {
                stateTransitionLock.lock();
                try {
                    if (state.compareAndSet(State.OPEN, State.HALF_OPEN)) {
                        halfOpenAttempts.set(0);
                    }
                } finally {
                    stateTransitionLock.unlock();
                }
                return halfOpenAttempts.incrementAndGet() <= halfOpenPermits;
            }
            return false;
        }

        // HALF_OPEN
        return halfOpenAttempts.incrementAndGet() <= halfOpenPermits;
    }

    private void onSuccess() {
        stateTransitionLock.lock();
        try {
            failureCount.set(0);
            state.set(State.CLOSED);
        } finally {
            stateTransitionLock.unlock();
        }
    }

    private void onFailure() {
        lastFailureTime = Instant.now();
        if (failureCount.incrementAndGet() >= failureThreshold) {
            stateTransitionLock.lock();
            try {
                state.set(State.OPEN);
            } finally {
                stateTransitionLock.unlock();
            }
        }
    }

    public State state() { return state.get(); }
    public int failureCount() { return failureCount.get(); }

    public static class CircuitOpenException extends RuntimeException {
        public CircuitOpenException(String message) { super(message); }
    }
}

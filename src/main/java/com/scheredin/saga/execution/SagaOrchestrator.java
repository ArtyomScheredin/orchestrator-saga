package com.scheredin.saga.execution;

import com.scheredin.saga.core.SagaDefinition;
import com.scheredin.saga.core.SagaStep;
import com.scheredin.saga.event.EventStore;
import com.scheredin.saga.event.SagaEvent;
import com.scheredin.saga.event.SagaState;
import com.scheredin.saga.retry.CircuitBreaker;
import com.scheredin.saga.retry.RetryPolicy;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Level;
import java.util.logging.Logger;

public class SagaOrchestrator implements AutoCloseable {

    private static final Logger log = Logger.getLogger(SagaOrchestrator.class.getName());

    private final EventStore eventStore;
    private final IdempotencyGuard idempotencyGuard;
    private final RetryPolicy retryPolicy;
    private final CircuitBreaker circuitBreaker;
    private final ExecutorService executor;
    private final Semaphore backpressure;

    private SagaOrchestrator(Builder builder) {
        this.eventStore = builder.eventStore;
        this.idempotencyGuard = builder.idempotencyGuard;
        this.retryPolicy = builder.retryPolicy;
        this.circuitBreaker = builder.circuitBreaker;
        this.backpressure = new Semaphore(builder.maxConcurrentSagas);

        AtomicInteger threadCounter = new AtomicInteger(0);
        this.executor = Executors.newFixedThreadPool(builder.threadPoolSize, r -> {
            Thread t = new Thread(r, "saga-worker-" + threadCounter.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    public CompletableFuture<SagaResult> execute(SagaDefinition saga, Map<String, Object> context) {
        return execute(saga, context, UUID.randomUUID().toString());
    }

    public CompletableFuture<SagaResult> execute(SagaDefinition saga, Map<String, Object> context, String idempotencyKey) {
        if (!idempotencyGuard.tryAcquire(idempotencyKey)) {
            log.info("Duplicate execution rejected: " + idempotencyKey);
            return CompletableFuture.completedFuture(new SagaResult(
                    UUID.nameUUIDFromBytes(idempotencyKey.getBytes()),
                    SagaState.Status.COMPLETED,
                    Duration.ZERO, 0, 0,
                    Optional.of("Duplicate, already processed")
            ));
        }

        return CompletableFuture.supplyAsync(() -> {
            acquireBackpressure();
            try {
                return doExecute(saga, new ConcurrentHashMap<>(context));
            } finally {
                backpressure.release();
            }
        }, executor);
    }

    private SagaResult doExecute(SagaDefinition saga, ConcurrentHashMap<String, Object> context) {
        UUID sagaId = UUID.randomUUID();
        Instant startTime = Instant.now();
        List<SagaStep> steps = saga.steps();
        int lastCompleted = -1;
        String failureReason = null;

        eventStore.append(new SagaEvent.SagaStarted(sagaId, saga.name(), Instant.now()));
        log.info("[" + sagaId + "] Saga '" + saga.name() + "' started, " + steps.size() + " steps");

        for (int i = 0; i < steps.size(); i++) {
            SagaStep step = steps.get(i);
            eventStore.append(new SagaEvent.StepStarted(sagaId, step.name(), i, Instant.now()));

            try {
                int stepIndex = i;
                circuitBreaker.execute(() -> {
                    retryPolicy.executeVoid(() -> step.action().execute(context));
                    return null;
                });
                eventStore.append(new SagaEvent.StepCompleted(sagaId, step.name(), i, Instant.now()));
                lastCompleted = i;
                log.fine("[" + sagaId + "] Step '" + step.name() + "' completed");
            } catch (Exception e) {
                failureReason = step.name() + ": " + e.getMessage();
                eventStore.append(new SagaEvent.StepFailed(sagaId, step.name(), i, e.getMessage(), Instant.now()));
                log.log(Level.WARNING, "[" + sagaId + "] Step '" + step.name() + "' failed", e);
                break;
            }
        }

        if (lastCompleted == steps.size() - 1) {
            eventStore.append(new SagaEvent.SagaCompleted(sagaId, Instant.now()));
            log.info("[" + sagaId + "] Saga completed successfully");
            return new SagaResult(sagaId, SagaState.Status.COMPLETED,
                    Duration.between(startTime, Instant.now()), lastCompleted + 1, 0, Optional.empty());
        }

        int compensated = compensate(sagaId, steps, context, lastCompleted);
        SagaState state = eventStore.reconstruct(sagaId);

        return new SagaResult(sagaId, state.status(),
                Duration.between(startTime, Instant.now()), lastCompleted + 1, compensated,
                Optional.ofNullable(failureReason));
    }

    private int compensate(UUID sagaId, List<SagaStep> steps, ConcurrentHashMap<String, Object> context, int lastCompleted) {
        log.info("[" + sagaId + "] Starting compensation from step " + lastCompleted);
        int compensated = 0;

        for (int i = lastCompleted; i >= 0; i--) {
            SagaStep step = steps.get(i);
            eventStore.append(new SagaEvent.CompensationStarted(sagaId, step.name(), i, Instant.now()));

            try {
                retryPolicy.executeVoid(() -> step.compensation().execute(context));
                eventStore.append(new SagaEvent.CompensationCompleted(sagaId, step.name(), i, Instant.now()));
                compensated++;
                log.fine("[" + sagaId + "] Compensation for '" + step.name() + "' completed");
            } catch (Exception e) {
                eventStore.append(new SagaEvent.CompensationFailed(sagaId, step.name(), i, e.getMessage(), Instant.now()));
                log.log(Level.SEVERE, "[" + sagaId + "] Compensation for '" + step.name() + "' failed", e);
            }
        }

        SagaState state = eventStore.reconstruct(sagaId);
        if (state.status() != SagaState.Status.FAILED) {
            eventStore.append(new SagaEvent.SagaRolledBack(sagaId, Instant.now()));
        }

        return compensated;
    }

    private void acquireBackpressure() {
        try {
            if (!backpressure.tryAcquire(30, TimeUnit.SECONDS)) {
                throw new RejectedExecutionException("Backpressure limit reached, saga rejected");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while waiting for backpressure permit", e);
        }
    }

    public EventStore eventStore() { return eventStore; }
    public IdempotencyGuard idempotencyGuard() { return idempotencyGuard; }

    @Override
    public void close() {
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private EventStore eventStore = new EventStore();
        private IdempotencyGuard idempotencyGuard = new IdempotencyGuard();
        private RetryPolicy retryPolicy = RetryPolicy.defaultPolicy();
        private CircuitBreaker circuitBreaker = CircuitBreaker.defaultBreaker();
        private int threadPoolSize = Runtime.getRuntime().availableProcessors();
        private int maxConcurrentSagas = 100;

        public Builder eventStore(EventStore eventStore) { this.eventStore = eventStore; return this; }
        public Builder idempotencyGuard(IdempotencyGuard guard) { this.idempotencyGuard = guard; return this; }
        public Builder retryPolicy(RetryPolicy policy) { this.retryPolicy = policy; return this; }
        public Builder circuitBreaker(CircuitBreaker breaker) { this.circuitBreaker = breaker; return this; }
        public Builder threadPoolSize(int size) { this.threadPoolSize = size; return this; }
        public Builder maxConcurrentSagas(int max) { this.maxConcurrentSagas = max; return this; }

        public SagaOrchestrator build() {
            return new SagaOrchestrator(this);
        }
    }
}

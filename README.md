# Saga Orchestrator

Lightweight concurrent saga orchestrator for distributed transactions in Java 21.

## What it does

Executes multi-step distributed transactions with automatic compensation (rollback) on failure. Built for high-throughput scenarios where you need consistency guarantees across multiple services.

## Features

- **Event Sourcing** — full audit trail of every saga execution, state reconstructed from events
- **Idempotency** — duplicate executions rejected by idempotency key
- **Retry with exponential backoff** — configurable retry policy with jitter
- **Circuit Breaker** — protects downstream services from cascading failures (closed/open/half-open states)
- **Backpressure** — semaphore-based concurrency limit prevents system overload
- **Concurrent execution** — sagas execute on a dedicated thread pool via CompletableFuture

## Usage

```java
SagaOrchestrator orchestrator = SagaOrchestrator.builder()
    .retryPolicy(new RetryPolicy(3, Duration.ofMillis(100), 0.2))
    .maxConcurrentSagas(50)
    .threadPoolSize(8)
    .build();

SagaDefinition saga = SagaDefinition.builder("payment-processing")
    .step("reserve-funds",
        ctx -> accountService.reserve(ctx.get("amount")),
        ctx -> accountService.release(ctx.get("amount")))
    .step("charge",
        ctx -> paymentGateway.charge(ctx.get("amount")),
        ctx -> paymentGateway.refund(ctx.get("transactionId")))
    .step("notify",
        ctx -> notificationService.send(ctx.get("userId")),
        ctx -> { /* notifications don't need compensation */ })
    .build();

SagaResult result = orchestrator.execute(saga, context, "payment-key-123").get();

if (result.isSuccess()) {
    // all steps completed
} else {
    // steps were compensated, check result.failureReason()
}
```

## How compensation works

If step N fails, the orchestrator runs compensations for steps N-1, N-2, ..., 0 in reverse order. Each compensation is also retried according to the retry policy.

```
Step 1: reserve  ✓
Step 2: charge   ✓
Step 3: notify   ✗ (failed)
  → compensate charge  ✓
  → compensate reserve ✓
Result: ROLLED_BACK
```

## Architecture

```
SagaOrchestrator
├── EventStore (append-only, ConcurrentHashMap + CopyOnWriteArrayList)
├── IdempotencyGuard (ConcurrentHashMap, prevents duplicate execution)
├── RetryPolicy (exponential backoff with jitter)
├── CircuitBreaker (failure counting, state transitions with ReentrantLock)
├── Semaphore (backpressure, limits concurrent sagas)
└── ExecutorService (fixed thread pool for async execution)
```

## Build & Test

```bash
./gradlew test
```

Requires Java 21.

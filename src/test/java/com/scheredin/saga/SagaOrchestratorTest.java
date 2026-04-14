package com.scheredin.saga;

import com.scheredin.saga.core.SagaDefinition;
import com.scheredin.saga.event.EventStore;
import com.scheredin.saga.event.SagaState;
import com.scheredin.saga.execution.SagaOrchestrator;
import com.scheredin.saga.execution.SagaResult;
import com.scheredin.saga.retry.RetryPolicy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class SagaOrchestratorTest {

    private SagaOrchestrator orchestrator;

    @BeforeEach
    void setUp() {
        orchestrator = SagaOrchestrator.builder()
                .retryPolicy(new RetryPolicy(2, Duration.ofMillis(10), 0))
                .threadPoolSize(4)
                .maxConcurrentSagas(10)
                .build();
    }

    @AfterEach
    void tearDown() {
        orchestrator.close();
    }

    @Test
    void successfulSagaExecutesAllSteps() throws Exception {
        List<String> executed = Collections.synchronizedList(new ArrayList<>());

        SagaDefinition saga = SagaDefinition.builder("payment")
                .step("reserve", ctx -> executed.add("reserve"), ctx -> executed.add("undo-reserve"))
                .step("charge", ctx -> executed.add("charge"), ctx -> executed.add("undo-charge"))
                .step("notify", ctx -> executed.add("notify"), ctx -> executed.add("undo-notify"))
                .build();

        SagaResult result = orchestrator.execute(saga, Map.of()).get(5, TimeUnit.SECONDS);

        assertThat(result.isSuccess()).isTrue();
        assertThat(result.stepsExecuted()).isEqualTo(3);
        assertThat(result.stepsCompensated()).isEqualTo(0);
        assertThat(executed).containsExactly("reserve", "charge", "notify");
    }

    @Test
    void failedStepTriggersCompensation() throws Exception {
        List<String> executed = Collections.synchronizedList(new ArrayList<>());

        SagaDefinition saga = SagaDefinition.builder("payment")
                .step("reserve", ctx -> executed.add("reserve"), ctx -> executed.add("undo-reserve"))
                .step("charge", ctx -> { throw new RuntimeException("insufficient funds"); }, ctx -> executed.add("undo-charge"))
                .step("notify", ctx -> executed.add("notify"), ctx -> executed.add("undo-notify"))
                .build();

        SagaResult result = orchestrator.execute(saga, Map.of()).get(5, TimeUnit.SECONDS);

        assertThat(result.isSuccess()).isFalse();
        assertThat(result.status()).isEqualTo(SagaState.Status.ROLLED_BACK);
        assertThat(result.stepsExecuted()).isEqualTo(1);
        assertThat(result.failureReason()).isPresent();
        assertThat(executed).containsExactly("reserve", "undo-reserve");
    }

    @Test
    void contextIsSharedBetweenSteps() throws Exception {
        SagaDefinition saga = SagaDefinition.builder("context-test")
                .step("produce", ctx -> ctx.put("orderId", "ORD-123"), ctx -> {})
                .step("consume", ctx -> {
                    if (!"ORD-123".equals(ctx.get("orderId"))) {
                        throw new RuntimeException("context not shared");
                    }
                }, ctx -> {})
                .build();

        SagaResult result = orchestrator.execute(saga, new ConcurrentHashMap<>()).get(5, TimeUnit.SECONDS);
        assertThat(result.isSuccess()).isTrue();
    }

    @Test
    void idempotencyRejectsDuplicateExecution() throws Exception {
        AtomicInteger counter = new AtomicInteger(0);

        SagaDefinition saga = SagaDefinition.builder("idempotent")
                .step("action", ctx -> counter.incrementAndGet(), ctx -> {})
                .build();

        String key = "payment-123";
        SagaResult first = orchestrator.execute(saga, Map.of(), key).get(5, TimeUnit.SECONDS);
        SagaResult second = orchestrator.execute(saga, Map.of(), key).get(5, TimeUnit.SECONDS);

        assertThat(first.isSuccess()).isTrue();
        assertThat(second.isSuccess()).isTrue();
        assertThat(counter.get()).isEqualTo(1);
    }

    @Test
    void retryRecoverFromTransientFailure() throws Exception {
        AtomicInteger attempts = new AtomicInteger(0);

        SagaDefinition saga = SagaDefinition.builder("retry-test")
                .step("flaky", ctx -> {
                    if (attempts.incrementAndGet() < 2) {
                        throw new RuntimeException("transient error");
                    }
                }, ctx -> {})
                .build();

        SagaResult result = orchestrator.execute(saga, Map.of()).get(5, TimeUnit.SECONDS);

        assertThat(result.isSuccess()).isTrue();
        assertThat(attempts.get()).isEqualTo(2);
    }

    @Test
    void concurrentSagasExecuteWithBackpressure() throws Exception {
        AtomicInteger concurrentCount = new AtomicInteger(0);
        AtomicInteger maxConcurrent = new AtomicInteger(0);

        SagaDefinition saga = SagaDefinition.builder("concurrent")
                .step("work", ctx -> {
                    int current = concurrentCount.incrementAndGet();
                    maxConcurrent.updateAndGet(max -> Math.max(max, current));
                    Thread.sleep(50);
                    concurrentCount.decrementAndGet();
                }, ctx -> {})
                .build();

        List<CompletableFuture<SagaResult>> futures = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            futures.add(orchestrator.execute(saga, Map.of()));
        }

        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(30, TimeUnit.SECONDS);

        long successCount = futures.stream()
                .map(f -> f.join())
                .filter(SagaResult::isSuccess)
                .count();

        assertThat(successCount).isEqualTo(20);
        assertThat(maxConcurrent.get()).isLessThanOrEqualTo(10);
    }

    @Test
    void eventStoreRecordsFullHistory() throws Exception {
        SagaDefinition saga = SagaDefinition.builder("audit")
                .step("step1", ctx -> {}, ctx -> {})
                .step("step2", ctx -> {}, ctx -> {})
                .build();

        SagaResult result = orchestrator.execute(saga, Map.of()).get(5, TimeUnit.SECONDS);

        var events = orchestrator.eventStore().getEvents(result.sagaId());
        assertThat(events).hasSize(6); // started + 2*(step_started + step_completed) + saga_completed

        SagaState state = orchestrator.eventStore().reconstruct(result.sagaId());
        assertThat(state.status()).isEqualTo(SagaState.Status.COMPLETED);
        assertThat(state.completedSteps()).containsExactlyInAnyOrder(0, 1);
    }

    @Test
    void compensationRunsInReverseOrder() throws Exception {
        List<String> compensations = Collections.synchronizedList(new ArrayList<>());

        SagaDefinition saga = SagaDefinition.builder("reverse-compensation")
                .step("A", ctx -> {}, ctx -> compensations.add("undo-A"))
                .step("B", ctx -> {}, ctx -> compensations.add("undo-B"))
                .step("C", ctx -> { throw new RuntimeException("fail"); }, ctx -> compensations.add("undo-C"))
                .build();

        orchestrator.execute(saga, Map.of()).get(5, TimeUnit.SECONDS);

        assertThat(compensations).containsExactly("undo-B", "undo-A");
    }
}

package com.scheredin.saga.event;

import java.time.Instant;
import java.util.UUID;

public sealed interface SagaEvent {

    UUID sagaId();
    Instant timestamp();

    record SagaStarted(UUID sagaId, String sagaName, Instant timestamp) implements SagaEvent {}

    record StepStarted(UUID sagaId, String stepName, int stepIndex, Instant timestamp) implements SagaEvent {}

    record StepCompleted(UUID sagaId, String stepName, int stepIndex, Instant timestamp) implements SagaEvent {}

    record StepFailed(UUID sagaId, String stepName, int stepIndex, String error, Instant timestamp) implements SagaEvent {}

    record CompensationStarted(UUID sagaId, String stepName, int stepIndex, Instant timestamp) implements SagaEvent {}

    record CompensationCompleted(UUID sagaId, String stepName, int stepIndex, Instant timestamp) implements SagaEvent {}

    record CompensationFailed(UUID sagaId, String stepName, int stepIndex, String error, Instant timestamp) implements SagaEvent {}

    record SagaCompleted(UUID sagaId, Instant timestamp) implements SagaEvent {}

    record SagaRolledBack(UUID sagaId, Instant timestamp) implements SagaEvent {}
}

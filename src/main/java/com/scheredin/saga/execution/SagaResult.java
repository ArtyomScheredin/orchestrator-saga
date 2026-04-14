package com.scheredin.saga.execution;

import com.scheredin.saga.event.SagaState;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

public record SagaResult(
        UUID sagaId,
        SagaState.Status status,
        Duration duration,
        int stepsExecuted,
        int stepsCompensated,
        Optional<String> failureReason
) {
    public boolean isSuccess() {
        return status == SagaState.Status.COMPLETED;
    }
}

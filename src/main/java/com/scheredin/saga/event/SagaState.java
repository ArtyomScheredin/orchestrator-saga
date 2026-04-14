package com.scheredin.saga.event;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

public class SagaState {

    public enum Status { PENDING, RUNNING, COMPLETED, ROLLING_BACK, ROLLED_BACK, FAILED }

    private final UUID sagaId;
    private Status status = Status.PENDING;
    private final Set<Integer> completedSteps = new HashSet<>();
    private final Set<Integer> failedSteps = new HashSet<>();
    private final Set<Integer> compensatedSteps = new HashSet<>();
    private int lastStepIndex = -1;

    public SagaState(UUID sagaId) {
        this.sagaId = sagaId;
    }

    public void apply(SagaEvent event) {
        switch (event) {
            case SagaEvent.SagaStarted e -> status = Status.RUNNING;
            case SagaEvent.StepStarted e -> lastStepIndex = Math.max(lastStepIndex, e.stepIndex());
            case SagaEvent.StepCompleted e -> completedSteps.add(e.stepIndex());
            case SagaEvent.StepFailed e -> {
                failedSteps.add(e.stepIndex());
                status = Status.ROLLING_BACK;
            }
            case SagaEvent.CompensationStarted e -> {}
            case SagaEvent.CompensationCompleted e -> compensatedSteps.add(e.stepIndex());
            case SagaEvent.CompensationFailed e -> status = Status.FAILED;
            case SagaEvent.SagaCompleted e -> status = Status.COMPLETED;
            case SagaEvent.SagaRolledBack e -> status = Status.ROLLED_BACK;
        }
    }

    public UUID sagaId() { return sagaId; }
    public Status status() { return status; }
    public Set<Integer> completedSteps() { return Set.copyOf(completedSteps); }
    public Set<Integer> failedSteps() { return Set.copyOf(failedSteps); }
    public Set<Integer> compensatedSteps() { return Set.copyOf(compensatedSteps); }
    public int lastStepIndex() { return lastStepIndex; }
}

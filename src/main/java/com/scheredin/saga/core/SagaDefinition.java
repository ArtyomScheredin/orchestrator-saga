package com.scheredin.saga.core;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class SagaDefinition {

    private final String name;
    private final List<SagaStep> steps;

    private SagaDefinition(String name, List<SagaStep> steps) {
        this.name = name;
        this.steps = Collections.unmodifiableList(steps);
    }

    public String name() { return name; }
    public List<SagaStep> steps() { return steps; }
    public int size() { return steps.size(); }

    public static Builder builder(String name) {
        return new Builder(name);
    }

    public static class Builder {
        private final String name;
        private final List<SagaStep> steps = new ArrayList<>();

        private Builder(String name) {
            this.name = name;
        }

        public Builder step(String stepName, SagaStep.StepAction action, SagaStep.StepAction compensation) {
            steps.add(SagaStep.of(stepName, action, compensation));
            return this;
        }

        public SagaDefinition build() {
            if (steps.isEmpty()) {
                throw new IllegalStateException("Saga must have at least one step");
            }
            return new SagaDefinition(name, new ArrayList<>(steps));
        }
    }
}

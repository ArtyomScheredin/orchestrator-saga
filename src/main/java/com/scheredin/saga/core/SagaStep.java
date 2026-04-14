package com.scheredin.saga.core;

import java.util.Map;

public record SagaStep(
        String name,
        StepAction action,
        StepAction compensation
) {

    @FunctionalInterface
    public interface StepAction {
        void execute(Map<String, Object> context) throws Exception;
    }

    public static SagaStep of(String name, StepAction action, StepAction compensation) {
        return new SagaStep(name, action, compensation);
    }
}

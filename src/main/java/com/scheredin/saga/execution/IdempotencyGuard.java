package com.scheredin.saga.execution;

import java.util.concurrent.ConcurrentHashMap;

public class IdempotencyGuard {

    private final ConcurrentHashMap<String, Boolean> processedKeys = new ConcurrentHashMap<>();

    public boolean tryAcquire(String idempotencyKey) {
        return processedKeys.putIfAbsent(idempotencyKey, Boolean.TRUE) == null;
    }

    public boolean isProcessed(String idempotencyKey) {
        return processedKeys.containsKey(idempotencyKey);
    }

    public void release(String idempotencyKey) {
        processedKeys.remove(idempotencyKey);
    }

    public int size() {
        return processedKeys.size();
    }
}

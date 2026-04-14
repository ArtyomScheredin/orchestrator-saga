package com.scheredin.saga.event;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class EventStore {

    private final ConcurrentHashMap<UUID, CopyOnWriteArrayList<SagaEvent>> store = new ConcurrentHashMap<>();

    public void append(SagaEvent event) {
        store.computeIfAbsent(event.sagaId(), k -> new CopyOnWriteArrayList<>()).add(event);
    }

    public List<SagaEvent> getEvents(UUID sagaId) {
        var events = store.get(sagaId);
        return events == null ? List.of() : List.copyOf(events);
    }

    public SagaState reconstruct(UUID sagaId) {
        var events = getEvents(sagaId);
        var state = new SagaState(sagaId);
        for (SagaEvent event : events) {
            state.apply(event);
        }
        return state;
    }

    public int totalEvents() {
        return store.values().stream().mapToInt(List::size).sum();
    }
}

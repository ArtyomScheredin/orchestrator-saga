package com.scheredin.saga;

import com.scheredin.saga.retry.CircuitBreaker;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CircuitBreakerTest {

    @Test
    void closedBreakerAllowsExecution() throws Exception {
        CircuitBreaker breaker = new CircuitBreaker(3, Duration.ofSeconds(5), 1);

        String result = breaker.execute(() -> "ok");

        assertThat(result).isEqualTo("ok");
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void breakerOpensAfterThreshold() {
        CircuitBreaker breaker = new CircuitBreaker(3, Duration.ofSeconds(30), 1);

        for (int i = 0; i < 3; i++) {
            try {
                breaker.execute(() -> { throw new RuntimeException("fail"); });
            } catch (Exception ignored) {}
        }

        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.OPEN);
        assertThatThrownBy(() -> breaker.execute(() -> "should not run"))
                .isInstanceOf(CircuitBreaker.CircuitOpenException.class);
    }

    @Test
    void breakerTransitionsToHalfOpenAfterTimeout() throws Exception {
        CircuitBreaker breaker = new CircuitBreaker(2, Duration.ofMillis(50), 1);

        for (int i = 0; i < 2; i++) {
            try {
                breaker.execute(() -> { throw new RuntimeException("fail"); });
            } catch (Exception ignored) {}
        }
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.OPEN);

        Thread.sleep(100);

        String result = breaker.execute(() -> "recovered");
        assertThat(result).isEqualTo("recovered");
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }

    @Test
    void successResetsFailureCount() throws Exception {
        CircuitBreaker breaker = new CircuitBreaker(3, Duration.ofSeconds(30), 1);

        try {
            breaker.execute(() -> { throw new RuntimeException("fail"); });
        } catch (Exception ignored) {}
        try {
            breaker.execute(() -> { throw new RuntimeException("fail"); });
        } catch (Exception ignored) {}

        breaker.execute(() -> "success");

        assertThat(breaker.failureCount()).isEqualTo(0);
        assertThat(breaker.state()).isEqualTo(CircuitBreaker.State.CLOSED);
    }
}

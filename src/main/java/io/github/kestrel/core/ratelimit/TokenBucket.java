package io.github.kestrel.core.ratelimit;

import java.util.concurrent.atomic.AtomicReference;

/**
 * Lock-free CAS token bucket rate limiter with nanosecond precision and zero external dependencies.
 */
public final class TokenBucket {

    private record State(double tokens, long lastRefillNanos) {
    }

    private final double ratePerNano;
    private final double capacity;
    private final AtomicReference<State> state;

    public TokenBucket(int qps, double burstMultiplier) {
        if (qps <= 0) {
            throw new IllegalArgumentException("qps must be positive");
        }
        double mult = Math.max(1.0, burstMultiplier);
        this.ratePerNano = qps / 1_000_000_000.0;
        this.capacity = Math.max(1.0, Math.floor(qps * mult));
        this.state = new AtomicReference<>(new State(this.capacity, System.nanoTime()));
    }

    public boolean tryAcquire() {
        while (true) {
            State current = state.get();
            long now = System.nanoTime();
            long elapsed = Math.max(0L, now - current.lastRefillNanos());
            double refilled = Math.min(capacity, current.tokens() + elapsed * ratePerNano);
            if (refilled < 1.0) {
                return false;
            }
            State next = new State(refilled - 1.0, now);
            if (state.compareAndSet(current, next)) {
                return true;
            }
        }
    }
}

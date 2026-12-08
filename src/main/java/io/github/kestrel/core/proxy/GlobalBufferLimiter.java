package io.github.kestrel.core.proxy;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Global in-flight body buffering byte cap to prevent high-concurrency body inspection from exhausting direct memory.
 */
public final class GlobalBufferLimiter {

    private final long maxBytes;
    private final AtomicLong usedBytes = new AtomicLong(0);

    public GlobalBufferLimiter(long maxBytes) {
        this.maxBytes = maxBytes;
    }

    public boolean tryAcquire(long bytes) {
        if (bytes <= 0 || maxBytes <= 0) {
            return true;
        }
        while (true) {
            long current = usedBytes.get();
            long next = current + bytes;
            if (next > maxBytes) {
                return false;
            }
            if (usedBytes.compareAndSet(current, next)) {
                return true;
            }
        }
    }

    public void release(long bytes) {
        if (bytes <= 0 || maxBytes <= 0) {
            return;
        }
        long after = usedBytes.addAndGet(-bytes);
        if (after < 0) {
            usedBytes.compareAndSet(after, 0);
        }
    }

    public long currentUsedBytes() {
        return usedBytes.get();
    }
}

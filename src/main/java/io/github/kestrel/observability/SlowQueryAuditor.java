package io.github.kestrel.observability;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;

/**
 * Asynchronous slow-query auditor backed by a bounded queue and a single daemon thread.
 * Drops records when saturated so slow disk/logging I/O never blocks Netty EventLoop threads.
 */
public class SlowQueryAuditor {

    private static final Logger SLOW_LOG = LoggerFactory.getLogger("kestrel.slowquery");

    public record SlowQueryEvent(
            long requestId,
            String user,
            String cluster,
            String backend,
            String method,
            String uri,
            String action,
            int status,
            double costMs
    ) {
    }

    private final long thresholdMs;
    private final BlockingQueue<SlowQueryEvent> queue;
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final LongAdder droppedCount = new LongAdder();
    private final Thread workerThread;

    public SlowQueryAuditor(long thresholdMs, int queueCapacity) {
        this.thresholdMs = thresholdMs;
        this.queue = new ArrayBlockingQueue<>(Math.max(128, queueCapacity));
        this.workerThread = new Thread(this::drainLoop, "kestrel-slow-audit");
        this.workerThread.setDaemon(true);
        this.workerThread.start();
    }

    public boolean isSlow(double costMs) {
        return thresholdMs > 0 && costMs >= thresholdMs;
    }

    public void record(SlowQueryEvent event) {
        if (!queue.offer(event)) {
            droppedCount.increment();
        }
    }

    public boolean recordIfSlow(SlowQueryEvent event) {
        if (!isSlow(event.costMs())) {
            return false;
        }
        record(event);
        return true;
    }

    public long getDroppedCount() {
        return droppedCount.sum();
    }

    private void drainLoop() {
        while (running.get() || !queue.isEmpty()) {
            try {
                SlowQueryEvent event = queue.take();
                SLOW_LOG.warn("SLOW_QUERY reqId={} user={} cluster={} backend={} method={} uri={} action={} status={} costMs={}",
                        event.requestId(), event.user(), event.cluster(), event.backend(), event.method(), event.uri(), event.action(), event.status(), String.format("%.2f", event.costMs()));
            } catch (InterruptedException e) {
                if (!running.get()) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    public void shutdown() {
        running.set(false);
        workerThread.interrupt();
    }
}

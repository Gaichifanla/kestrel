package io.github.kestrel.observability;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;

/**
 * Lock-free Prometheus metrics collector with zero external metrics library overhead.
 * Exposes counters, latency histograms, slow query counts, active connections, and backend health gauges.
 */
public class ProxyMetrics {

    private static final double[] LATENCY_BUCKETS_MS = {1.0, 5.0, 20.0, 100.0, 500.0};

    private record RequestKey(String cluster, String action, int status) {
    }

    private record LatencyKey(String cluster, String action) {
    }

    private record NodeKey(String cluster, String node) {
    }

    private static final class LatencyHistogram {
        final LongAdder[] bucketCounts = new LongAdder[LATENCY_BUCKETS_MS.length + 1];
        final LongAdder totalCount = new LongAdder();
        final LongAdder totalMicros = new LongAdder();

        LatencyHistogram() {
            for (int i = 0; i < bucketCounts.length; i++) {
                bucketCounts[i] = new LongAdder();
            }
        }

        void record(double elapsedMs) {
            totalCount.increment();
            totalMicros.add((long) (elapsedMs * 1000.0));
            for (int i = 0; i < LATENCY_BUCKETS_MS.length; i++) {
                if (elapsedMs <= LATENCY_BUCKETS_MS[i]) {
                    bucketCounts[i].increment();
                }
            }
            bucketCounts[LATENCY_BUCKETS_MS.length].increment();
        }
    }

    private final LongAdder activeConnections = new LongAdder();
    private final Map<RequestKey, LongAdder> requestCounts = new ConcurrentHashMap<>();
    private final Map<Integer, LongAdder> rejectedCounts = new ConcurrentHashMap<>();
    private final Map<String, LongAdder> slowQueryCounts = new ConcurrentHashMap<>();
    private final Map<LatencyKey, LatencyHistogram> latencyHistograms = new ConcurrentHashMap<>();
    private final Map<NodeKey, Boolean> backendNodeHealth = new ConcurrentHashMap<>();

    public void onConnectionOpen() {
        activeConnections.increment();
    }

    public void onConnectionClose() {
        activeConnections.decrement();
    }

    public void recordRequest(String cluster, String action, int status, double elapsedMs) {
        String c = cluster != null ? cluster : "unknown";
        String a = action != null ? action : "UNKNOWN";
        requestCounts.computeIfAbsent(new RequestKey(c, a, status), k -> new LongAdder()).increment();
        latencyHistograms.computeIfAbsent(new LatencyKey(c, a), k -> new LatencyHistogram()).record(elapsedMs);
    }

    public void recordRejected(int status) {
        rejectedCounts.computeIfAbsent(status, k -> new LongAdder()).increment();
    }

    public void recordSlowQuery(String cluster) {
        String c = cluster != null ? cluster : "unknown";
        slowQueryCounts.computeIfAbsent(c, k -> new LongAdder()).increment();
    }

    public void setBackendNodeHealth(String cluster, String nodeAddress, boolean healthy) {
        backendNodeHealth.put(new NodeKey(cluster, nodeAddress), healthy);
    }

    public String toPrometheusText() {
        StringBuilder sb = new StringBuilder(1024);

        sb.append("# HELP kestrel_active_connections Current active client connections\n");
        sb.append("# TYPE kestrel_active_connections gauge\n");
        sb.append("kestrel_active_connections ").append(activeConnections.sum()).append('\n');

        sb.append("# HELP kestrel_requests_total Total proxied requests by cluster, action, and status\n");
        sb.append("# TYPE kestrel_requests_total counter\n");
        for (Map.Entry<RequestKey, LongAdder> entry : requestCounts.entrySet()) {
            RequestKey k = entry.getKey();
            sb.append("kestrel_requests_total{cluster=\"").append(escapeLabel(k.cluster()))
                    .append("\",action=\"").append(escapeLabel(k.action()))
                    .append("\",status=\"").append(k.status())
                    .append("\"} ").append(entry.getValue().sum()).append('\n');
        }

        sb.append("# HELP kestrel_requests_rejected_total Total requests rejected by Kestrel filters\n");
        sb.append("# TYPE kestrel_requests_rejected_total counter\n");
        for (Map.Entry<Integer, LongAdder> entry : rejectedCounts.entrySet()) {
            sb.append("kestrel_requests_rejected_total{status=\"").append(entry.getKey())
                    .append("\"} ").append(entry.getValue().sum()).append('\n');
        }

        sb.append("# HELP kestrel_slow_queries_total Total slow queries exceeding threshold\n");
        sb.append("# TYPE kestrel_slow_queries_total counter\n");
        for (Map.Entry<String, LongAdder> entry : slowQueryCounts.entrySet()) {
            sb.append("kestrel_slow_queries_total{cluster=\"").append(escapeLabel(entry.getKey()))
                    .append("\"} ").append(entry.getValue().sum()).append('\n');
        }

        sb.append("# HELP kestrel_request_duration_ms Request latency histogram in milliseconds\n");
        sb.append("# TYPE kestrel_request_duration_ms histogram\n");
        for (Map.Entry<LatencyKey, LatencyHistogram> entry : latencyHistograms.entrySet()) {
            LatencyKey k = entry.getKey();
            LatencyHistogram h = entry.getValue();
            String c = escapeLabel(k.cluster());
            String a = escapeLabel(k.action());
            for (int i = 0; i < LATENCY_BUCKETS_MS.length; i++) {
                sb.append("kestrel_request_duration_ms_bucket{cluster=\"").append(c)
                        .append("\",action=\"").append(a)
                        .append("\",le=\"").append(LATENCY_BUCKETS_MS[i])
                        .append("\"} ").append(h.bucketCounts[i].sum()).append('\n');
            }
            sb.append("kestrel_request_duration_ms_bucket{cluster=\"").append(c)
                    .append("\",action=\"").append(a)
                    .append("\",le=\"+Inf\"} ").append(h.bucketCounts[LATENCY_BUCKETS_MS.length].sum()).append('\n');
            double sumMs = h.totalMicros.sum() / 1000.0;
            sb.append("kestrel_request_duration_ms_sum{cluster=\"").append(c)
                    .append("\",action=\"").append(a)
                    .append("\"} ").append(String.format("%.3f", sumMs)).append('\n');
            sb.append("kestrel_request_duration_ms_count{cluster=\"").append(c)
                    .append("\",action=\"").append(a)
                    .append("\"} ").append(h.totalCount.sum()).append('\n');
        }

        sb.append("# HELP kestrel_backend_node_up Backend Elasticsearch node health status (1=up, 0=down)\n");
        sb.append("# TYPE kestrel_backend_node_up gauge\n");
        for (Map.Entry<NodeKey, Boolean> entry : backendNodeHealth.entrySet()) {
            NodeKey k = entry.getKey();
            sb.append("kestrel_backend_node_up{cluster=\"").append(escapeLabel(k.cluster()))
                    .append("\",node=\"").append(escapeLabel(k.node()))
                    .append("\"} ").append(Boolean.TRUE.equals(entry.getValue()) ? 1 : 0).append('\n');
        }

        return sb.toString();
    }

    private static String escapeLabel(String raw) {
        if (raw == null) {
            return "";
        }
        return raw.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }
}

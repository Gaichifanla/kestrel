package io.github.kestrel.core.cluster;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.client.BackendConnectionPool;
import io.github.kestrel.core.context.BackendNode;
import io.github.kestrel.observability.ProxyMetrics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically probes backend Elasticsearch nodes via HTTP/HTTPS GET / using virtual threads to:
 * 1) Automatically eject unhealthy nodes after consecutive failures, evict their pooled connections, and restore on recovery.
 * 2) Auto-detect the backend Elasticsearch version from the root JSON response.
 */
public class ClusterHealthChecker {

    private static final Logger log = LoggerFactory.getLogger(ClusterHealthChecker.class);
    private static final JsonFactory JSON_FACTORY = new JsonFactory();

    private final ClusterRegistry clusterRegistry;
    private final BackendConnectionPool connectionPool;
    private final ProxyMetrics metrics;
    private final ProxyConfig.HealthCheckConfig config;
    private final HttpClient plainHttpClient;
    private final Map<String, HttpClient> tlsHttpClients = new ConcurrentHashMap<>();
    private final Map<String, Integer> failureCounts = new ConcurrentHashMap<>();
    private final ExecutorService probeExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private ScheduledExecutorService scheduler;

    public ClusterHealthChecker(ClusterRegistry clusterRegistry, BackendConnectionPool connectionPool, ProxyMetrics metrics, ProxyConfig.HealthCheckConfig config) {
        this.clusterRegistry = clusterRegistry;
        this.connectionPool = connectionPool;
        this.metrics = metrics;
        this.config = config != null ? config : new ProxyConfig.HealthCheckConfig();
        this.plainHttpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(500, this.config.getTimeoutMs())))
                .build();
    }

    public void start() {
        for (ClusterRegistry.ClusterEntry cluster : clusterRegistry.allClusters()) {
            for (BackendNode node : cluster.loadBalancer().getNodes()) {
                metrics.setBackendNodeHealth(cluster.name(), node.address(), true);
            }
        }
        if (!config.isEnabled()) {
            return;
        }
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "kestrel-health-checker");
            t.setDaemon(true);
            return t;
        });
        long intervalMs = Math.max(1000, config.getIntervalMs());
        scheduler.scheduleWithFixedDelay(this::probeAll, 0, intervalMs, TimeUnit.MILLISECONDS);
    }

    public void probeAll() {
        for (ClusterRegistry.ClusterEntry cluster : clusterRegistry.allClusters()) {
            for (BackendNode node : cluster.loadBalancer().getNodes()) {
                probeExecutor.submit(() -> probeNode(cluster, node));
            }
        }
    }

    private void probeNode(ClusterRegistry.ClusterEntry cluster, BackendNode node) {
        String key = cluster.name() + "|" + node.address();
        String scheme = cluster.isTlsEnabled() ? "https" : "http";
        HttpClient client = resolveHttpClient(cluster);
        try {
            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(URI.create(scheme + "://" + node.address() + "/"))
                    .timeout(Duration.ofMillis(Math.max(500, config.getTimeoutMs())))
                    .GET();
            if (cluster.basicAuthHeader() != null) {
                reqBuilder.header("Authorization", cluster.basicAuthHeader());
            }

            HttpResponse<String> resp = client.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                failureCounts.put(key, 0);
                if (!cluster.loadBalancer().isHealthy(node)) {
                    cluster.loadBalancer().markHealthy(node);
                    log.info("Backend node recovered: cluster={} node={}", cluster.name(), node.address());
                }
                metrics.setBackendNodeHealth(cluster.name(), node.address(), true);
                String version = extractEsVersion(resp.body());
                if (version != null && !version.equals(cluster.detectedVersion())) {
                    cluster.setDetectedVersion(version);
                    log.info("Detected Elasticsearch version: cluster={} version={}", cluster.name(), version);
                }
                return;
            }
            recordFailure(cluster, node, key, "HTTP " + resp.statusCode());
        } catch (Exception e) {
            recordFailure(cluster, node, key, e.getClass().getSimpleName() + ": " + e.getMessage());
        }
    }

    private HttpClient resolveHttpClient(ClusterRegistry.ClusterEntry cluster) {
        if (!cluster.isTlsEnabled() || cluster.jdkSslContext() == null) {
            return plainHttpClient;
        }
        return tlsHttpClients.computeIfAbsent(cluster.name(), k -> HttpClient.newBuilder()
                .connectTimeout(Duration.ofMillis(Math.max(500, config.getTimeoutMs())))
                .sslContext(cluster.jdkSslContext())
                .build());
    }

    private void recordFailure(ClusterRegistry.ClusterEntry cluster, BackendNode node, String key, String reason) {
        int failures = failureCounts.merge(key, 1, Integer::sum);
        int threshold = Math.max(1, config.getUnhealthyThreshold());
        if (failures >= threshold && cluster.loadBalancer().isHealthy(node)) {
            cluster.loadBalancer().markUnhealthy(node);
            if (connectionPool != null) {
                connectionPool.evictNode(node);
            }
            metrics.setBackendNodeHealth(cluster.name(), node.address(), false);
            log.warn("Ejected unhealthy backend node and evicted pooled connections: cluster={} node={} failures={} reason={}", cluster.name(), node.address(), failures, reason);
        }
    }

    static String extractEsVersion(String body) {
        if (body == null || body.isEmpty()) {
            return null;
        }
        try (JsonParser parser = JSON_FACTORY.createParser(body)) {
            boolean inVersionObj = false;
            JsonToken token;
            while ((token = parser.nextToken()) != null) {
                if (token == JsonToken.FIELD_NAME && "version".equals(parser.currentName())) {
                    if (parser.nextToken() == JsonToken.START_OBJECT) {
                        inVersionObj = true;
                    }
                } else if (inVersionObj && token == JsonToken.FIELD_NAME && "number".equals(parser.currentName())) {
                    if (parser.nextToken() == JsonToken.VALUE_STRING) {
                        return parser.getText();
                    }
                } else if (inVersionObj && token == JsonToken.END_OBJECT) {
                    break;
                }
            }
        } catch (Exception ignored) {
            return null;
        }
        return null;
    }

    public void shutdown() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        probeExecutor.shutdownNow();
    }
}

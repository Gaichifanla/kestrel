package io.github.kestrel.core.cluster;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.client.RoundRobinLoadBalancer;
import io.github.kestrel.core.context.BackendNode;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * In-memory registry of physical Elasticsearch clusters with health-aware load balancing,
 * detected ES version metadata, and pre-encoded backend Basic Auth credentials.
 */
public class ClusterRegistry {

    public static final class ClusterEntry {
        private final String name;
        private final RoundRobinLoadBalancer loadBalancer;
        private final String basicAuthHeader;
        private volatile String detectedVersion = "unknown";

        ClusterEntry(String name, RoundRobinLoadBalancer loadBalancer, String basicAuthHeader) {
            this.name = name;
            this.loadBalancer = loadBalancer;
            this.basicAuthHeader = basicAuthHeader;
        }

        public String name() {
            return name;
        }

        public RoundRobinLoadBalancer loadBalancer() {
            return loadBalancer;
        }

        public String basicAuthHeader() {
            return basicAuthHeader;
        }

        public String detectedVersion() {
            return detectedVersion;
        }

        public void setDetectedVersion(String detectedVersion) {
            this.detectedVersion = detectedVersion;
        }
    }

    private final String defaultCluster;
    private final Map<String, ClusterEntry> clusters;

    public ClusterRegistry(ProxyConfig config) {
        Map<String, ClusterEntry> map = new LinkedHashMap<>();

        if (config.getClusters() != null && !config.getClusters().isEmpty()) {
            for (var entry : config.getClusters().entrySet()) {
                String name = entry.getKey();
                ProxyConfig.ClusterConfig cfg = entry.getValue();
                List<BackendNode> nodes = cfg.getNodes().stream().map(n -> new BackendNode(n.getHost(), n.getPort())).toList();
                String authHeader = encodeBasicAuth(cfg.getUsername(), cfg.getPassword());
                map.put(name, new ClusterEntry(name, new RoundRobinLoadBalancer(nodes), authHeader));
            }
        } else if (config.getBackend() != null && !config.getBackend().getNodes().isEmpty()) {
            String fallbackName = config.getDefaultCluster() != null ? config.getDefaultCluster() : "default";
            List<BackendNode> nodes = config.getBackend().getNodes().stream().map(n -> new BackendNode(n.getHost(), n.getPort())).toList();
            map.put(fallbackName, new ClusterEntry(fallbackName, new RoundRobinLoadBalancer(nodes), null));
        }

        if (map.isEmpty()) {
            throw new IllegalArgumentException("ClusterRegistry requires at least one configured cluster.");
        }

        this.clusters = Collections.unmodifiableMap(map);
        String configuredDefault = config.getDefaultCluster();
        this.defaultCluster = (configuredDefault != null && map.containsKey(configuredDefault)) ? configuredDefault : map.keySet().iterator().next();
    }

    public ClusterTarget selectTarget(String clusterName) {
        String resolved = (clusterName == null || clusterName.isBlank()) ? defaultCluster : clusterName;
        ClusterEntry entry = clusters.get(resolved);
        if (entry == null) {
            return null;
        }
        return new ClusterTarget(entry.name(), entry.loadBalancer().select(), entry.basicAuthHeader());
    }

    public ClusterTarget selectDefaultTarget() {
        return selectTarget(defaultCluster);
    }

    public Collection<ClusterEntry> allClusters() {
        return clusters.values();
    }

    public Map<String, List<String>> describeClusters() {
        Map<String, List<String>> summary = new LinkedHashMap<>();
        for (ClusterEntry entry : clusters.values()) {
            List<String> addresses = entry.loadBalancer().getNodes().stream().map(BackendNode::address).toList();
            summary.put(entry.name(), addresses);
        }
        return summary;
    }

    public String toHealthJson() {
        StringBuilder sb = new StringBuilder(256);
        sb.append("{\"status\":\"UP\",\"clusters\":{");
        boolean firstCluster = true;
        for (ClusterEntry entry : clusters.values()) {
            if (!firstCluster) {
                sb.append(',');
            }
            firstCluster = false;
            sb.append('"').append(entry.name()).append("\":{\"version\":\"").append(entry.detectedVersion()).append("\",\"nodes\":[");
            boolean firstNode = true;
            for (BackendNode node : entry.loadBalancer().getNodes()) {
                if (!firstNode) {
                    sb.append(',');
                }
                firstNode = false;
                sb.append("{\"address\":\"").append(node.address()).append("\",\"healthy\":").append(entry.loadBalancer().isHealthy(node)).append('}');
            }
            sb.append("]}");
        }
        sb.append("}}");
        return sb.toString();
    }

    private static String encodeBasicAuth(String username, String password) {
        if (username == null || username.isEmpty()) {
            return null;
        }
        String raw = username + ":" + (password != null ? password : "");
        return "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }
}

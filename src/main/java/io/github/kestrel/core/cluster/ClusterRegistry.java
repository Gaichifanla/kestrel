package io.github.kestrel.core.cluster;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.client.RoundRobinLoadBalancer;
import io.github.kestrel.core.context.BackendNode;
import io.netty.handler.ssl.SslContext;

import javax.net.ssl.SSLContext;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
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
        private final SslContext nettySslContext;
        private final SSLContext jdkSslContext;
        private volatile String detectedVersion = "unknown";

        ClusterEntry(String name, RoundRobinLoadBalancer loadBalancer, String basicAuthHeader, SslContext nettySslContext, SSLContext jdkSslContext) {
            this.name = name;
            this.loadBalancer = loadBalancer;
            this.basicAuthHeader = basicAuthHeader;
            this.nettySslContext = nettySslContext;
            this.jdkSslContext = jdkSslContext;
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

        public SslContext nettySslContext() {
            return nettySslContext;
        }

        public SSLContext jdkSslContext() {
            return jdkSslContext;
        }

        public boolean isTlsEnabled() {
            return nettySslContext != null;
        }

        public String detectedVersion() {
            return detectedVersion;
        }

        public void setDetectedVersion(String detectedVersion) {
            this.detectedVersion = detectedVersion;
        }
    }

    private static final ObjectMapper JSON_MAPPER = new ObjectMapper();

    private final String defaultCluster;
    private final Map<String, ClusterEntry> clusters;

    public ClusterRegistry(ProxyConfig config) {
        Map<String, ClusterEntry> map = new LinkedHashMap<>();

        if (config.getClusters() != null && !config.getClusters().isEmpty()) {
            for (Map.Entry<String, ProxyConfig.ClusterConfig> entry : config.getClusters().entrySet()) {
                String name = entry.getKey();
                ProxyConfig.ClusterConfig cfg = entry.getValue();
                List<BackendNode> nodes = cfg.getNodes().stream().map(n -> new BackendNode(n.getHost(), n.getPort())).toList();
                String authHeader = encodeBasicAuth(cfg.getUsername(), cfg.getPassword());
                SslContext nettySsl = SslContextFactory.buildNettyClientContext(cfg.getTls());
                SSLContext jdkSsl = SslContextFactory.buildJdkClientContext(cfg.getTls());
                map.put(name, new ClusterEntry(name, new RoundRobinLoadBalancer(nodes), authHeader, nettySsl, jdkSsl));
            }
        } else if (config.getBackend() != null && !config.getBackend().getNodes().isEmpty()) {
            String fallbackName = config.getDefaultCluster() != null ? config.getDefaultCluster() : "default";
            List<BackendNode> nodes = config.getBackend().getNodes().stream().map(n -> new BackendNode(n.getHost(), n.getPort())).toList();
            map.put(fallbackName, new ClusterEntry(fallbackName, new RoundRobinLoadBalancer(nodes), null, null, null));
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
        return new ClusterTarget(entry.name(), entry.loadBalancer().select(), entry.basicAuthHeader(), entry.nettySslContext());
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

    public boolean isAnyNodeHealthy() {
        for (ClusterEntry entry : clusters.values()) {
            for (BackendNode node : entry.loadBalancer().getNodes()) {
                if (entry.loadBalancer().isHealthy(node)) {
                    return true;
                }
            }
        }
        return false;
    }

    public String toHealthJson() {
        Map<String, Object> clusterDetails = new LinkedHashMap<>();
        for (ClusterEntry entry : clusters.values()) {
            List<Map<String, Object>> nodeList = new ArrayList<>();
            for (BackendNode node : entry.loadBalancer().getNodes()) {
                Map<String, Object> n = new LinkedHashMap<>(2);
                n.put("address", node.address());
                n.put("healthy", entry.loadBalancer().isHealthy(node));
                nodeList.add(n);
            }
            Map<String, Object> c = new LinkedHashMap<>(2);
            c.put("version", entry.detectedVersion());
            c.put("nodes", nodeList);
            clusterDetails.put(entry.name(), c);
        }

        Map<String, Object> root = new LinkedHashMap<>(2);
        root.put("status", isAnyNodeHealthy() ? "UP" : "DOWN");
        root.put("clusters", clusterDetails);
        try {
            return JSON_MAPPER.writeValueAsString(root);
        } catch (JsonProcessingException e) {
            return "{\"status\":\"UP\"}";
        }
    }

    private static String encodeBasicAuth(String username, String password) {
        if (username == null || username.isEmpty()) {
            return null;
        }
        String raw = username + ":" + (password != null ? password : "");
        return "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }
}

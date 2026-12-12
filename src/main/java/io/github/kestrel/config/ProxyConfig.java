package io.github.kestrel.config;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public class ProxyConfig {

    private ServerConfig server = new ServerConfig();
    private String defaultCluster = "default";
    private BackendConfig backend = new BackendConfig();
    private Map<String, ClusterConfig> clusters = new LinkedHashMap<>();
    private AuthConfig auth = new AuthConfig();
    private RateLimitConfig rateLimit = new RateLimitConfig();
    private GuardConfig guard = new GuardConfig();
    private ObservabilityConfig observability = new ObservabilityConfig();
    private HealthCheckConfig healthCheck = new HealthCheckConfig();

    public ServerConfig getServer() {
        return server;
    }

    public void setServer(ServerConfig server) {
        this.server = server;
    }

    public String getDefaultCluster() {
        return defaultCluster;
    }

    public void setDefaultCluster(String defaultCluster) {
        this.defaultCluster = defaultCluster;
    }

    public BackendConfig getBackend() {
        return backend;
    }

    public void setBackend(BackendConfig backend) {
        this.backend = backend;
    }

    public Map<String, ClusterConfig> getClusters() {
        return clusters;
    }

    public void setClusters(Map<String, ClusterConfig> clusters) {
        this.clusters = clusters;
    }

    public AuthConfig getAuth() {
        return auth;
    }

    public void setAuth(AuthConfig auth) {
        this.auth = auth;
    }

    public RateLimitConfig getRateLimit() {
        return rateLimit;
    }

    public void setRateLimit(RateLimitConfig rateLimit) {
        this.rateLimit = rateLimit;
    }

    public GuardConfig getGuard() {
        return guard;
    }

    public void setGuard(GuardConfig guard) {
        this.guard = guard;
    }

    public ObservabilityConfig getObservability() {
        return observability;
    }

    public void setObservability(ObservabilityConfig observability) {
        this.observability = observability;
    }

    public HealthCheckConfig getHealthCheck() {
        return healthCheck;
    }

    public void setHealthCheck(HealthCheckConfig healthCheck) {
        this.healthCheck = healthCheck;
    }

    public static class ServerConfig {
        private String host = "0.0.0.0";
        private int port = 19200;
        private int bossThreads = 1;
        private int workerThreads = 0;

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }

        public int getBossThreads() {
            return bossThreads;
        }

        public void setBossThreads(int bossThreads) {
            this.bossThreads = bossThreads;
        }

        public int getWorkerThreads() {
            return workerThreads;
        }

        public void setWorkerThreads(int workerThreads) {
            this.workerThreads = workerThreads;
        }
    }

    public static class BackendConfig {
        private List<NodeConfig> nodes = new ArrayList<>();
        private int connectTimeoutMs = 3000;
        private int readTimeoutMs = 30000;
        private int maxConnectionsPerNodePerEventLoop = 16;
        private int maxPendingAcquires = 1024;
        private long maxTotalBufferedBytes = 64L * 1024 * 1024;
        private int clientIdleTimeoutSeconds = 120;
        private int backendIdleTimeoutSeconds = 60;

        public List<NodeConfig> getNodes() {
            return nodes;
        }

        public void setNodes(List<NodeConfig> nodes) {
            this.nodes = nodes;
        }

        public int getConnectTimeoutMs() {
            return connectTimeoutMs;
        }

        public void setConnectTimeoutMs(int connectTimeoutMs) {
            this.connectTimeoutMs = connectTimeoutMs;
        }

        public int getReadTimeoutMs() {
            return readTimeoutMs;
        }

        public void setReadTimeoutMs(int readTimeoutMs) {
            this.readTimeoutMs = readTimeoutMs;
        }

        public long getMaxTotalBufferedBytes() {
            return maxTotalBufferedBytes;
        }

        public void setMaxTotalBufferedBytes(long maxTotalBufferedBytes) {
            this.maxTotalBufferedBytes = maxTotalBufferedBytes;
        }

        public int getClientIdleTimeoutSeconds() {
            return clientIdleTimeoutSeconds;
        }

        public void setClientIdleTimeoutSeconds(int clientIdleTimeoutSeconds) {
            this.clientIdleTimeoutSeconds = clientIdleTimeoutSeconds;
        }

        public int getBackendIdleTimeoutSeconds() {
            return backendIdleTimeoutSeconds;
        }

        public void setBackendIdleTimeoutSeconds(int backendIdleTimeoutSeconds) {
            this.backendIdleTimeoutSeconds = backendIdleTimeoutSeconds;
        }

        public int getMaxConnectionsPerNodePerEventLoop() {
            return maxConnectionsPerNodePerEventLoop;
        }

        public void setMaxConnectionsPerNodePerEventLoop(int maxConnectionsPerNodePerEventLoop) {
            this.maxConnectionsPerNodePerEventLoop = maxConnectionsPerNodePerEventLoop;
        }

        public int getMaxPendingAcquires() {
            return maxPendingAcquires;
        }

        public void setMaxPendingAcquires(int maxPendingAcquires) {
            this.maxPendingAcquires = maxPendingAcquires;
        }
    }

    public static class ClusterConfig {
        private List<NodeConfig> nodes = new ArrayList<>();
        private String username = "";
        private String password = "";
        private TlsConfig tls = new TlsConfig();

        public List<NodeConfig> getNodes() {
            return nodes;
        }

        public void setNodes(List<NodeConfig> nodes) {
            this.nodes = nodes;
        }

        public String getUsername() {
            return username;
        }

        public void setUsername(String username) {
            this.username = username;
        }

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public TlsConfig getTls() {
            return tls;
        }

        public void setTls(TlsConfig tls) {
            this.tls = tls;
        }
    }

    public static class TlsConfig {
        private boolean enabled = false;
        private boolean insecureSkipVerify = false;
        private String trustCertPath = "";

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isInsecureSkipVerify() {
            return insecureSkipVerify;
        }

        public void setInsecureSkipVerify(boolean insecureSkipVerify) {
            this.insecureSkipVerify = insecureSkipVerify;
        }

        public String getTrustCertPath() {
            return trustCertPath;
        }

        public void setTrustCertPath(String trustCertPath) {
            this.trustCertPath = trustCertPath;
        }
    }

    public static class NodeConfig {
        private String host;
        private int port = 9200;

        public NodeConfig() {
        }

        public NodeConfig(String host, int port) {
            this.host = host;
            this.port = port;
        }

        public String getHost() {
            return host;
        }

        public void setHost(String host) {
            this.host = host;
        }

        public int getPort() {
            return port;
        }

        public void setPort(int port) {
            this.port = port;
        }
    }

    public static class AuthConfig {
        private boolean enabled = false;
        private Map<String, AccountConfig> accounts = new LinkedHashMap<>();

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public Map<String, AccountConfig> getAccounts() {
            return accounts;
        }

        public void setAccounts(Map<String, AccountConfig> accounts) {
            this.accounts = accounts;
        }
    }

    public static class AccountConfig {
        private String password = "";
        private String cluster = "default";
        private List<String> allowedIndices = List.of("*");
        private boolean allowWrite = true;
        private boolean allowAdmin = false;
        private boolean allowMonitor = false;
        private int rateLimitQps = 0;

        public String getPassword() {
            return password;
        }

        public void setPassword(String password) {
            this.password = password;
        }

        public String getCluster() {
            return cluster;
        }

        public void setCluster(String cluster) {
            this.cluster = cluster;
        }

        public List<String> getAllowedIndices() {
            return allowedIndices;
        }

        public void setAllowedIndices(List<String> allowedIndices) {
            this.allowedIndices = allowedIndices;
        }

        public boolean isAllowWrite() {
            return allowWrite;
        }

        public void setAllowWrite(boolean allowWrite) {
            this.allowWrite = allowWrite;
        }

        public boolean isAllowAdmin() {
            return allowAdmin;
        }

        public void setAllowAdmin(boolean allowAdmin) {
            this.allowAdmin = allowAdmin;
        }

        public boolean isAllowMonitor() {
            return allowMonitor;
        }

        public void setAllowMonitor(boolean allowMonitor) {
            this.allowMonitor = allowMonitor;
        }

        public int getRateLimitQps() {
            return rateLimitQps;
        }

        public void setRateLimitQps(int rateLimitQps) {
            this.rateLimitQps = rateLimitQps;
        }
    }

    public static class RateLimitConfig {
        private boolean enabled = false;
        private int defaultQps = 0;
        private double burstMultiplier = 1.5;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public int getDefaultQps() {
            return defaultQps;
        }

        public void setDefaultQps(int defaultQps) {
            this.defaultQps = defaultQps;
        }

        public double getBurstMultiplier() {
            return burstMultiplier;
        }

        public void setBurstMultiplier(double burstMultiplier) {
            this.burstMultiplier = burstMultiplier;
        }
    }

    public static class GuardConfig {
        private boolean enabled = true;
        private boolean blockWildcardDelete = true;
        private int maxSearchBodyBytes = 1024 * 1024;
        private int maxBulkInspectBytes = 10 * 1024 * 1024;
        private boolean inspectBulkMetadata = true;
        private int maxFromPlusSize = 10000;
        private int maxSize = 1000;
        private boolean blockLeadingWildcard = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public boolean isBlockWildcardDelete() {
            return blockWildcardDelete;
        }

        public void setBlockWildcardDelete(boolean blockWildcardDelete) {
            this.blockWildcardDelete = blockWildcardDelete;
        }

        public int getMaxSearchBodyBytes() {
            return maxSearchBodyBytes;
        }

        public void setMaxSearchBodyBytes(int maxSearchBodyBytes) {
            this.maxSearchBodyBytes = maxSearchBodyBytes;
        }

        public int getMaxBulkInspectBytes() {
            return maxBulkInspectBytes;
        }

        public void setMaxBulkInspectBytes(int maxBulkInspectBytes) {
            this.maxBulkInspectBytes = maxBulkInspectBytes;
        }

        public boolean isInspectBulkMetadata() {
            return inspectBulkMetadata;
        }

        public void setInspectBulkMetadata(boolean inspectBulkMetadata) {
            this.inspectBulkMetadata = inspectBulkMetadata;
        }

        public int getMaxFromPlusSize() {
            return maxFromPlusSize;
        }

        public void setMaxFromPlusSize(int maxFromPlusSize) {
            this.maxFromPlusSize = maxFromPlusSize;
        }

        public int getMaxSize() {
            return maxSize;
        }

        public void setMaxSize(int maxSize) {
            this.maxSize = maxSize;
        }

        public boolean isBlockLeadingWildcard() {
            return blockLeadingWildcard;
        }

        public void setBlockLeadingWildcard(boolean blockLeadingWildcard) {
            this.blockLeadingWildcard = blockLeadingWildcard;
        }
    }

    public static class ObservabilityConfig {
        private long slowQueryThresholdMs = 500;
        private int auditQueueCapacity = 4096;
        private boolean metricsEnabled = true;

        public long getSlowQueryThresholdMs() {
            return slowQueryThresholdMs;
        }

        public void setSlowQueryThresholdMs(long slowQueryThresholdMs) {
            this.slowQueryThresholdMs = slowQueryThresholdMs;
        }

        public int getAuditQueueCapacity() {
            return auditQueueCapacity;
        }

        public void setAuditQueueCapacity(int auditQueueCapacity) {
            this.auditQueueCapacity = auditQueueCapacity;
        }

        public boolean isMetricsEnabled() {
            return metricsEnabled;
        }

        public void setMetricsEnabled(boolean metricsEnabled) {
            this.metricsEnabled = metricsEnabled;
        }
    }

    public static class HealthCheckConfig {
        private boolean enabled = true;
        private long intervalMs = 10000;
        private int timeoutMs = 2000;
        private int unhealthyThreshold = 3;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public long getIntervalMs() {
            return intervalMs;
        }

        public void setIntervalMs(long intervalMs) {
            this.intervalMs = intervalMs;
        }

        public int getTimeoutMs() {
            return timeoutMs;
        }

        public void setTimeoutMs(int timeoutMs) {
            this.timeoutMs = timeoutMs;
        }

        public int getUnhealthyThreshold() {
            return unhealthyThreshold;
        }

        public void setUnhealthyThreshold(int unhealthyThreshold) {
            this.unhealthyThreshold = unhealthyThreshold;
        }
    }
}

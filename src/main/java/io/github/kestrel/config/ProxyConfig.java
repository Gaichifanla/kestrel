package io.github.kestrel.config;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Kestrel 代理全局配置模型，与 kestrel.yaml 一一对应。
 */
public class ProxyConfig {

    /** 代理服务端监听配置 */
    private ServerConfig server = new ServerConfig();
    /** 未开启鉴权或未指定目标集群时默认转发的集群名 */
    private String defaultCluster = "default";
    /** 后端连接池、超时及全局缓冲限额配置 */
    private BackendConfig backend = new BackendConfig();
    /** 后端物理 ES 集群映射表（集群逻辑名 -> 集群配置） */
    private Map<String, ClusterConfig> clusters = new LinkedHashMap<>();
    /** HTTP Basic Auth 多账号认证与权限配置 */
    private AuthConfig auth = new AuthConfig();
    /** 全局/突发限流配置 */
    private RateLimitConfig rateLimit = new RateLimitConfig();
    /** 高危操作、DSL 与 Bulk 安全防护配置 */
    private GuardConfig guard = new GuardConfig();
    /** 慢查询审计与 Prometheus 指标配置 */
    private ObservabilityConfig observability = new ObservabilityConfig();
    /** 后端节点主动健康检查与 ES 版本探测配置 */
    private HealthCheckConfig healthCheck = new HealthCheckConfig();

    /**
     * 校验当前配置对象的合法性，防止脏配置进入运行期（在 ConfigLoader 与 ProxyServer 启动时调用）。
     */
    public void validate() {
        if (server == null) {
            throw new IllegalArgumentException("server configuration must not be null.");
        }
        server.validate();

        boolean hasClusters = clusters != null && !clusters.isEmpty();
        boolean hasLegacyNodes = backend != null && backend.getNodes() != null && !backend.getNodes().isEmpty();
        if (!hasClusters && !hasLegacyNodes) {
            throw new IllegalArgumentException("At least one Elasticsearch cluster or backend node must be configured.");
        }
        if (hasClusters) {
            for (Map.Entry<String, ClusterConfig> entry : clusters.entrySet()) {
                if (entry.getValue() == null) {
                    throw new IllegalArgumentException("Cluster '" + entry.getKey() + "' configuration must not be null.");
                }
                entry.getValue().validate(entry.getKey());
            }
        }
        if (auth != null) {
            auth.validate(hasClusters ? clusters : null);
        }
    }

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

    /**
     * 代理服务端 Netty 监听配置。
     */
    public static class ServerConfig {
        /** 监听地址，默认 0.0.0.0 */
        private String host = "0.0.0.0";
        /** 监听端口，默认 19200 */
        private int port = 19200;
        /** Netty Boss 线程数（接收新连接），默认 1 */
        private int bossThreads = 1;
        /** Netty Worker IO 线程数，0 表示使用 Netty 默认值（CPU 核数 * 2） */
        private int workerThreads = 0;

        public void validate() {
            if (port < 0 || port > 65535) {
                throw new IllegalArgumentException("Invalid server.port: " + port);
            }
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

    /**
     * 后端连接池、超时与全局缓冲限额配置。
     */
    public static class BackendConfig {
        /** 单集群简化模式下的后端节点列表（推荐使用顶层 clusters 多集群配置） */
        private List<NodeConfig> nodes = new ArrayList<>();
        /** 连接后端 ES 的 TCP 建连超时时间（毫秒） */
        private int connectTimeoutMs = 3000;
        /** 等待后端 ES 返回响应的读超时时间（毫秒），超时返回 504 */
        private int readTimeoutMs = 30000;
        /** 每个 EventLoop IO 线程对单个后端节点维护的最大连接数 */
        private int maxConnectionsPerNodePerEventLoop = 16;
        /** 连接池满时允许排队等待获取连接的最大请求数 */
        private int maxPendingAcquires = 1024;
        /** 全局按需 Body 检查缓冲内存上限（字节，默认 64MB），超限返回 429 */
        private long maxTotalBufferedBytes = 64L * 1024 * 1024;
        /** 前端客户端空闲连接超时关闭时间（秒），0 表示不主动关闭 */
        private int clientIdleTimeoutSeconds = 120;
        /** 连接池内后端 ES 空闲长连接自动回收时间（秒），防僵尸连接 */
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

    /**
     * 单个物理 ES 集群配置。
     */
    public static class ClusterConfig {
        /** 集群下所有后端 ES 节点列表 */
        private List<NodeConfig> nodes = new ArrayList<>();
        /** 后端 ES 自身认证用户名（可选，转发时自动替换前端凭证） */
        private String username = "";
        /** 后端 ES 自身认证密码（可选） */
        private String password = "";
        /** 后端 HTTPS/TLS 连接配置 */
        private TlsConfig tls = new TlsConfig();

        public void validate(String clusterName) {
            if (nodes == null || nodes.isEmpty()) {
                throw new IllegalArgumentException("Cluster '" + clusterName + "' must define at least one node.");
            }
            for (NodeConfig node : nodes) {
                if (node == null || node.getHost() == null || node.getHost().isBlank() || node.getPort() <= 0 || node.getPort() > 65535) {
                    String desc = node == null ? "null" : node.getHost() + ":" + node.getPort();
                    throw new IllegalArgumentException("Invalid node in cluster '" + clusterName + "': " + desc);
                }
            }
        }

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

    /**
     * 后端 ES HTTPS/TLS 配置。
     */
    public static class TlsConfig {
        /** 是否开启 HTTPS 连接后端 ES */
        private boolean enabled = false;
        /** 是否跳过服务端证书校验（仅测试/自签证书使用） */
        private boolean insecureSkipVerify = false;
        /** 自定义 CA 信任证书路径（PEM 格式，留空则使用 JVM 默认信任库） */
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

    /**
     * 单个后端 ES 节点地址配置。
     */
    public static class NodeConfig {
        /** 节点 IP 或主机名 */
        private String host;
        /** 节点 HTTP/HTTPS 端口，默认 9200 */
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

    /**
     * HTTP Basic Auth 认证总配置。
     */
    public static class AuthConfig {
        /** 是否开启账号鉴权，关闭时所有请求透传至默认集群 */
        private boolean enabled = false;
        /** 账号清单（用户名 -> 账号权限配置） */
        private Map<String, AccountConfig> accounts = new LinkedHashMap<>();

        public void validate(Map<String, ClusterConfig> knownClusters) {
            if (!enabled) {
                return;
            }
            if (accounts == null || accounts.isEmpty()) {
                throw new IllegalArgumentException("auth.enabled is true but no accounts are configured.");
            }
            for (Map.Entry<String, AccountConfig> entry : accounts.entrySet()) {
                String user = entry.getKey();
                AccountConfig acc = entry.getValue();
                if (acc == null || acc.getPassword() == null || acc.getPassword().isEmpty()) {
                    throw new IllegalArgumentException("Account '" + user + "' must have a non-empty password.");
                }
                if (knownClusters != null && (acc.getCluster() == null || !knownClusters.containsKey(acc.getCluster()))) {
                    throw new IllegalArgumentException("Account '" + user + "' references unknown cluster '" + acc.getCluster() + "'.");
                }
            }
        }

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

    /**
     * 单个业务账号的权限、路由与限流配置。
     */
    public static class AccountConfig {
        /** 账号密码 */
        private String password = "";
        /** 绑定的目标物理集群名称 */
        private String cluster = "default";
        /** 允许访问的索引白名单（支持精确名、前缀通配 orders-*、全量通配 *） */
        private List<String> allowedIndices = List.of("*");
        /** 是否允许文档写入（INDEX_DOC / DELETE_DOC / BULK） */
        private boolean allowWrite = true;
        /** 是否允许索引与集群高危管理操作（INDEX_WRITE / CLUSTER_WRITE） */
        private boolean allowAdmin = false;
        /** 是否允许只读监控与代理管理端点（CLUSTER_READ / _kestrel/health / _kestrel/metrics） */
        private boolean allowMonitor = false;
        /** 该账号独立的 QPS 限流上限，0 表示不限流 */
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

    /**
     * 令牌桶限流配置。
     */
    public static class RateLimitConfig {
        /** 是否开启全局兜底限流 */
        private boolean enabled = false;
        /** 全局共享 QPS 上限，0 表示不设全局上限 */
        private int defaultQps = 0;
        /** 突发流量容忍倍数（桶容量 = QPS * burstMultiplier） */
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

    /**
     * 高危操作、_search DSL 与 _bulk 元数据安全防护配置。
     */
    public static class GuardConfig {
        /** 防护总开关 */
        private boolean enabled = true;
        /** 是否禁止通配符删索引（DELETE /*、DELETE /_all、DELETE /logs-*） */
        private boolean blockWildcardDelete = true;
        /** 允许检查的 _search 请求体最大字节数（默认 1MB），超限返回 413 */
        private int maxSearchBodyBytes = 1024 * 1024;
        /** 允许检查的 _bulk 请求体最大字节数（默认 10MB），超限返回 413 */
        private int maxBulkInspectBytes = 10 * 1024 * 1024;
        /** 开启鉴权时是否扫描 _bulk 奇数行元数据校验 _index 权限 */
        private boolean inspectBulkMetadata = true;
        /** 深分页拦截阈值（from + size 上限，0 表示不限制） */
        private int maxFromPlusSize = 10000;
        /** 单次查询最大返回条数（size 上限，0 表示不限制） */
        private int maxSize = 1000;
        /** 是否拦截左模糊通配符查询（*abc / ?abc） */
        private boolean blockLeadingWildcard = true;
        /** 是否自动加载内置默认 DSL 防护规则基线（深分页、大 size、左模糊、script、regexp、大聚合、嵌套深度） */
        private boolean useDefaultRules = true;
        /** 自定义规则列表（按 id 覆写内置默认规则，或指定 type 新增规则） */
        private List<DslRuleConfig> rules = new ArrayList<>();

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

        public boolean isUseDefaultRules() {
            return useDefaultRules;
        }

        public void setUseDefaultRules(boolean useDefaultRules) {
            this.useDefaultRules = useDefaultRules;
        }

        public List<DslRuleConfig> getRules() {
            return rules;
        }

        public void setRules(List<DslRuleConfig> rules) {
            this.rules = rules;
        }
    }

    /**
     * 单条 DSL 防护规则配置（支持按 id 覆写内置规则，或按 type 新增自定义规则）。
     */
    public static class DslRuleConfig {
        /** 规则唯一标识；与内置规则同 id 时会合并覆写默认规则 */
        private String id;
        /** 规则类型（MAX_SIZE / MAX_FROM_PLUS_SIZE / NO_LEADING_WILDCARD / NO_SCRIPT / NO_REGEXP / MAX_AGG_SIZE / MAX_QUERY_DEPTH / MAX_AGG_DEPTH / FORBIDDEN_FIELD） */
        private String type;
        /** 是否启用该规则（覆写内置规则时可填 false 关闭） */
        private Boolean enabled;
        /** 命中后的动作：BLOCK（拦截回 403）或 WARN（仅打告警日志放行） */
        private String action;
        /** 生效集群白名单（留空表示对所有集群生效） */
        private List<String> clusters;
        /** 生效索引模式白名单，支持前缀通配如 orders-*（留空表示对所有索引生效） */
        private List<String> indices;
        /** 生效账号白名单（留空表示对所有账号生效） */
        private List<String> accounts;
        /** 豁免账号列表（命中豁免列表的账号跳过本条规则） */
        private List<String> exemptAccounts;
        /** 规则参数（如 maxSize、maxDepth、maxFromPlusSize、fields） */
        private Map<String, Object> params;

        public String getId() {
            return id;
        }

        public void setId(String id) {
            this.id = id;
        }

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public Boolean getEnabled() {
            return enabled;
        }

        public void setEnabled(Boolean enabled) {
            this.enabled = enabled;
        }

        public String getAction() {
            return action;
        }

        public void setAction(String action) {
            this.action = action;
        }

        public List<String> getClusters() {
            return clusters;
        }

        public void setClusters(List<String> clusters) {
            this.clusters = clusters;
        }

        public List<String> getIndices() {
            return indices;
        }

        public void setIndices(List<String> indices) {
            this.indices = indices;
        }

        public List<String> getAccounts() {
            return accounts;
        }

        public void setAccounts(List<String> accounts) {
            this.accounts = accounts;
        }

        public List<String> getExemptAccounts() {
            return exemptAccounts;
        }

        public void setExemptAccounts(List<String> exemptAccounts) {
            this.exemptAccounts = exemptAccounts;
        }

        public Map<String, Object> getParams() {
            return params;
        }

        public void setParams(Map<String, Object> params) {
            this.params = params;
        }
    }

    /**
     * 可观测性配置（慢查询审计与 Prometheus 指标）。
     */
    public static class ObservabilityConfig {
        /** 慢查询阈值（毫秒），超过则异步写入 kestrel.slowquery 日志，0 表示关闭 */
        private long slowQueryThresholdMs = 500;
        /** 异步慢查询审计队列容量（队满丢弃，不阻塞 IO 线程） */
        private int auditQueueCapacity = 4096;
        /** 是否暴露 /_kestrel/metrics Prometheus 指标端点 */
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

    /**
     * 后端 ES 节点主动健康检查与版本探测配置。
     */
    public static class HealthCheckConfig {
        /** 是否开启定时探活 */
        private boolean enabled = true;
        /** 探活轮询间隔（毫秒） */
        private long intervalMs = 10000;
        /** 单次探活请求超时时间（毫秒） */
        private int timeoutMs = 2000;
        /** 连续失败多少次后自动摘除节点并清理其旧连接池 */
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

package io.github.kestrel.core.server;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.client.BackendConnectionPool;
import io.github.kestrel.core.cluster.ClusterHealthChecker;
import io.github.kestrel.core.cluster.ClusterRegistry;
import io.github.kestrel.core.proxy.AdminEndpointHandler;
import io.github.kestrel.core.proxy.GlobalBufferLimiter;
import io.github.kestrel.core.proxy.ProxyFrontendHandler;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.filter.builtin.BasicAuthFilter;
import io.github.kestrel.filter.builtin.BulkGuardFilter;
import io.github.kestrel.filter.builtin.ClusterRouteFilter;
import io.github.kestrel.filter.builtin.DslGuardFilter;
import io.github.kestrel.filter.builtin.RateLimitFilter;
import io.github.kestrel.observability.ProxyMetrics;
import io.github.kestrel.observability.SlowQueryAuditor;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpServerExpectContinueHandler;
import io.netty.handler.timeout.IdleStateHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class ProxyServer {

    private static final Logger log = LoggerFactory.getLogger(ProxyServer.class);

    private final ProxyConfig config;
    private final List<ProxyFilter> spiFilters;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private BackendConnectionPool connectionPool;
    private ProxyMetrics metrics;
    private SlowQueryAuditor slowQueryAuditor;
    private ClusterHealthChecker healthChecker;
    private Channel serverChannel;

    public ProxyServer(ProxyConfig config, List<ProxyFilter> spiFilters) {
        this.config = config;
        this.spiFilters = List.copyOf(spiFilters);
    }

    public void start() throws InterruptedException {
        config.validate();
        ProxyConfig.ServerConfig serverCfg = config.getServer();
        ProxyConfig.BackendConfig backendCfg = config.getBackend();
        ClusterRegistry clusterRegistry = new ClusterRegistry(config);
        this.connectionPool = new BackendConnectionPool(backendCfg);
        this.metrics = new ProxyMetrics();

        ProxyConfig.ObservabilityConfig obsCfg = config.getObservability() != null ? config.getObservability() : new ProxyConfig.ObservabilityConfig();
        this.slowQueryAuditor = new SlowQueryAuditor(obsCfg.getSlowQueryThresholdMs(), obsCfg.getAuditQueueCapacity());
        this.healthChecker = new ClusterHealthChecker(clusterRegistry, connectionPool, metrics, config.getHealthCheck());
        this.healthChecker.start();

        BasicAuthFilter authFilter = new BasicAuthFilter(config.getAuth());
        List<ProxyFilter> assembledFilters = assembleFilters(authFilter, clusterRegistry);
        GlobalBufferLimiter bufferLimiter = new GlobalBufferLimiter(backendCfg.getMaxTotalBufferedBytes());
        boolean authEnabled = config.getAuth() != null && config.getAuth().isEnabled();
        boolean metricsEnabled = obsCfg.isMetricsEnabled();
        int readTimeoutMs = backendCfg.getReadTimeoutMs();
        int clientIdleSec = backendCfg.getClientIdleTimeoutSeconds();

        this.bossGroup = new NioEventLoopGroup(serverCfg.getBossThreads());
        this.workerGroup = serverCfg.getWorkerThreads() > 0 ? new NioEventLoopGroup(serverCfg.getWorkerThreads()) : new NioEventLoopGroup();

        ServerBootstrap bootstrap = new ServerBootstrap()
                .group(bossGroup, workerGroup)
                .channel(NioServerSocketChannel.class)
                .option(ChannelOption.SO_BACKLOG, 1024)
                .childOption(ChannelOption.TCP_NODELAY, true)
                .childOption(ChannelOption.SO_KEEPALIVE, true)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        if (clientIdleSec > 0) {
                            p.addLast("idle-state", new IdleStateHandler(0, 0, clientIdleSec, TimeUnit.SECONDS));
                        }
                        p.addLast("http-server-codec", new HttpServerCodec());
                        p.addLast("http-expect-continue", new HttpServerExpectContinueHandler());
                        p.addLast("admin-endpoint", new AdminEndpointHandler(authFilter, clusterRegistry, metrics, authEnabled, metricsEnabled));
                        p.addLast("proxy-frontend", new ProxyFrontendHandler(
                                assembledFilters, clusterRegistry, connectionPool, bufferLimiter,
                                metrics, slowQueryAuditor, authEnabled, readTimeoutMs));
                    }
                });

        this.serverChannel = bootstrap.bind(serverCfg.getHost(), serverCfg.getPort()).sync().channel();
        log.info("kestrel started on {}:{} authEnabled={} clusters={}", serverCfg.getHost(), getBoundPort(), authEnabled, clusterRegistry.describeClusters());
    }

    private List<ProxyFilter> assembleFilters(BasicAuthFilter authFilter, ClusterRegistry clusterRegistry) {
        List<ProxyFilter> all = new ArrayList<>(spiFilters.size() + 5);
        all.add(authFilter);
        all.add(new RateLimitFilter(config.getRateLimit(), config.getAuth()));
        all.add(new ClusterRouteFilter(clusterRegistry));
        all.add(new DslGuardFilter(config.getGuard()));
        all.add(new BulkGuardFilter(config.getGuard()));
        all.addAll(spiFilters);
        all.sort(Comparator.comparingInt(ProxyFilter::order));
        return List.copyOf(all);
    }

    public int getBoundPort() {
        if (serverChannel == null) {
            return -1;
        }
        return ((InetSocketAddress) serverChannel.localAddress()).getPort();
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (serverChannel != null) {
            serverChannel.closeFuture().sync();
        }
    }

    public void shutdown() {
        log.info("Shutting down kestrel...");
        if (healthChecker != null) {
            healthChecker.shutdown();
        }
        if (slowQueryAuditor != null) {
            slowQueryAuditor.shutdown();
        }
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (connectionPool != null) {
            connectionPool.close();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).syncUninterruptibly();
        }
        log.info("kestrel stopped.");
    }
}

package io.github.kestrel.core.server;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.client.BackendConnectionPool;
import io.github.kestrel.core.client.RoundRobinLoadBalancer;
import io.github.kestrel.core.context.BackendNode;
import io.github.kestrel.core.proxy.ProxyFrontendHandler;
import io.github.kestrel.filter.ProxyFilter;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.HttpServerCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetSocketAddress;
import java.util.List;

public class ProxyServer {

    private static final Logger log = LoggerFactory.getLogger(ProxyServer.class);

    private final ProxyConfig config;
    private final List<ProxyFilter> filters;

    private EventLoopGroup bossGroup;
    private EventLoopGroup workerGroup;
    private BackendConnectionPool connectionPool;
    private Channel serverChannel;

    public ProxyServer(ProxyConfig config, List<ProxyFilter> filters) {
        this.config = config;
        this.filters = List.copyOf(filters);
    }

    public void start() throws InterruptedException {
        ProxyConfig.ServerConfig serverCfg = config.getServer();
        List<BackendNode> nodes = config.getBackend().getNodes().stream()
                .map(n -> new BackendNode(n.getHost(), n.getPort()))
                .toList();

        RoundRobinLoadBalancer loadBalancer = new RoundRobinLoadBalancer(nodes);
        this.connectionPool = new BackendConnectionPool(config.getBackend());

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
                        ch.pipeline()
                                .addLast("http-server-codec", new HttpServerCodec())
                                .addLast("proxy-frontend", new ProxyFrontendHandler(filters, loadBalancer, connectionPool));
                    }
                });

        this.serverChannel = bootstrap.bind(serverCfg.getHost(), serverCfg.getPort()).sync().channel();
        List<String> backendAddresses = nodes.stream().map(BackendNode::address).toList();
        log.info("kestrel started on {}:{} -> backends={}", serverCfg.getHost(), getBoundPort(), backendAddresses);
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
        if (serverChannel != null) {
            serverChannel.close();
        }
        if (connectionPool != null) {
            connectionPool.close();
        }
        if (bossGroup != null) {
            bossGroup.shutdownGracefully();
        }
        if (workerGroup != null) {
            workerGroup.shutdownGracefully();
        }
        log.info("kestrel stopped.");
    }
}

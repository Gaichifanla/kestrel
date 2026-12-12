package io.github.kestrel.core.client;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.context.BackendNode;
import io.github.kestrel.core.proxy.ProxyBackendHandler;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.EventLoop;
import io.netty.channel.pool.AbstractChannelPoolHandler;
import io.netty.channel.pool.ChannelHealthChecker;
import io.netty.channel.pool.FixedChannelPool;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.handler.timeout.IdleStateHandler;
import io.netty.util.concurrent.Future;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * Maintains per-(EventLoop, BackendNode, TLS) FixedChannelPool instances so that
 * frontend and backend channels share the exact same Netty IO thread (zero thread hopping),
 * with automatic idle zombie-connection eviction and node-level pool cleanup on failover.
 */
public class BackendConnectionPool {

    private record PoolKey(EventLoop eventLoop, BackendNode node, boolean tlsEnabled) {
    }

    private final ProxyConfig.BackendConfig config;
    private final Map<PoolKey, FixedChannelPool> pools = new ConcurrentHashMap<>();

    public BackendConnectionPool(ProxyConfig.BackendConfig config) {
        this.config = config;
    }

    public Future<Channel> acquire(EventLoop eventLoop, BackendNode node) {
        return acquire(eventLoop, node, null);
    }

    public Future<Channel> acquire(EventLoop eventLoop, BackendNode node, SslContext sslContext) {
        boolean tls = sslContext != null;
        FixedChannelPool pool = pools.computeIfAbsent(new PoolKey(eventLoop, node, tls), k -> createPool(k, sslContext));
        return pool.acquire();
    }

    public void release(EventLoop eventLoop, BackendNode node, Channel channel) {
        release(eventLoop, node, false, channel);
    }

    public void release(EventLoop eventLoop, BackendNode node, boolean tlsEnabled, Channel channel) {
        if (channel == null) {
            return;
        }
        FixedChannelPool pool = pools.get(new PoolKey(eventLoop, node, tlsEnabled));
        if (pool != null) {
            pool.release(channel);
        } else {
            channel.close();
        }
    }

    /**
     * Closes and removes all pooled connections for an ejected/unhealthy backend node.
     */
    public void evictNode(BackendNode node) {
        pools.entrySet().removeIf(entry -> {
            if (entry.getKey().node().equals(node)) {
                entry.getValue().close();
                return true;
            }
            return false;
        });
    }

    private FixedChannelPool createPool(PoolKey key, SslContext sslContext) {
        int idleSec = config.getBackendIdleTimeoutSeconds();
        Bootstrap bootstrap = new Bootstrap()
                .group(key.eventLoop())
                .channel(NioSocketChannel.class)
                .option(ChannelOption.TCP_NODELAY, true)
                .option(ChannelOption.SO_KEEPALIVE, true)
                .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, config.getConnectTimeoutMs())
                .remoteAddress(key.node().host(), key.node().port());

        return new FixedChannelPool(
                bootstrap,
                new AbstractChannelPoolHandler() {
                    @Override
                    public void channelCreated(Channel ch) {
                        ChannelPipeline p = ch.pipeline();
                        if (sslContext != null) {
                            p.addLast("ssl", sslContext.newHandler(ch.alloc(), key.node().host(), key.node().port()));
                        }
                        if (idleSec > 0) {
                            p.addLast("backend-idle", new IdleStateHandler(0, 0, idleSec, TimeUnit.SECONDS));
                            p.addLast("backend-idle-close", new IdlePoolChannelCloser());
                        }
                        p.addLast("http-client-codec", new HttpClientCodec());
                    }
                },
                ChannelHealthChecker.ACTIVE,
                FixedChannelPool.AcquireTimeoutAction.FAIL,
                config.getConnectTimeoutMs(),
                config.getMaxConnectionsPerNodePerEventLoop(),
                config.getMaxPendingAcquires()
        );
    }

    public void close() {
        for (FixedChannelPool pool : pools.values()) {
            pool.close();
        }
        pools.clear();
    }

    /**
     * Closes pooled backend channels that sit idle without an active ProxyBackendHandler attached.
     */
    private static final class IdlePoolChannelCloser extends ChannelDuplexHandler {
        @Override
        public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
            if (evt instanceof IdleStateEvent && ctx.pipeline().get(ProxyBackendHandler.HANDLER_NAME) == null) {
                ctx.close();
                return;
            }
            super.userEventTriggered(ctx, evt);
        }
    }
}

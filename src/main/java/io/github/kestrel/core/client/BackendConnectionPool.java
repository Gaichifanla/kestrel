package io.github.kestrel.core.client;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.context.BackendNode;
import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoop;
import io.netty.channel.pool.AbstractChannelPoolHandler;
import io.netty.channel.pool.ChannelHealthChecker;
import io.netty.channel.pool.FixedChannelPool;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.handler.codec.http.HttpClientCodec;
import io.netty.util.concurrent.Future;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Maintains per-(EventLoop, BackendNode) FixedChannelPool instances so that
 * frontend and backend channels share the exact same Netty IO thread (zero thread hopping).
 */
public class BackendConnectionPool {

    private record PoolKey(EventLoop eventLoop, BackendNode node) {
    }

    private final ProxyConfig.BackendConfig config;
    private final Map<PoolKey, FixedChannelPool> pools = new ConcurrentHashMap<>();

    public BackendConnectionPool(ProxyConfig.BackendConfig config) {
        this.config = config;
    }

    public Future<Channel> acquire(EventLoop eventLoop, BackendNode node) {
        FixedChannelPool pool = pools.computeIfAbsent(new PoolKey(eventLoop, node), this::createPool);
        return pool.acquire();
    }

    public void release(EventLoop eventLoop, BackendNode node, Channel channel) {
        if (channel == null) {
            return;
        }
        FixedChannelPool pool = pools.get(new PoolKey(eventLoop, node));
        if (pool != null) {
            pool.release(channel);
        } else {
            channel.close();
        }
    }

    private FixedChannelPool createPool(PoolKey key) {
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
                        ch.pipeline().addLast("http-client-codec", new HttpClientCodec());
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
}

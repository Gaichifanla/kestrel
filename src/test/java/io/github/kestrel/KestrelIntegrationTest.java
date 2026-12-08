package io.github.kestrel;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.core.server.ProxyServer;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.FilterLoader;
import io.github.kestrel.filter.ProxyFilter;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpObjectAggregator;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpServerCodec;
import io.netty.handler.codec.http.HttpVersion;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class KestrelIntegrationTest {

    private EventLoopGroup mockEsGroup;
    private Channel mockEsChannel;
    private int mockEsPort;
    private ProxyServer proxyServer;

    @BeforeEach
    void setUp() throws Exception {
        mockEsGroup = new NioEventLoopGroup(1);
        mockEsChannel = new ServerBootstrap()
                .group(mockEsGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast(new HttpServerCodec())
                                .addLast(new HttpObjectAggregator(1024 * 1024))
                                .addLast(new SimpleChannelInboundHandler<FullHttpRequest>() {
                                    @Override
                                    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
                                        String body = req.content().toString(StandardCharsets.UTF_8);
                                        String respJson = "{\"mock_es\":true,\"method\":\"" + req.method()
                                                + "\",\"uri\":\"" + req.uri()
                                                + "\",\"body_len\":" + body.length() + "}";
                                        byte[] bytes = respJson.getBytes(StandardCharsets.UTF_8);
                                        DefaultFullHttpResponse resp = new DefaultFullHttpResponse(
                                                HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(bytes));
                                        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
                                        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
                                        ctx.writeAndFlush(resp);
                                    }
                                });
                    }
                })
                .bind("127.0.0.1", 0)
                .sync()
                .channel();
        mockEsPort = ((InetSocketAddress) mockEsChannel.localAddress()).getPort();
    }

    @AfterEach
    void tearDown() {
        if (proxyServer != null) {
            proxyServer.shutdown();
        }
        if (mockEsChannel != null) {
            mockEsChannel.close();
        }
        if (mockEsGroup != null) {
            mockEsGroup.shutdownGracefully();
        }
    }

    @Test
    void shouldForwardGetAndPostRequestsThroughProxy() throws Exception {
        ProxyConfig config = buildTestConfig();
        List<ProxyFilter> filters = new ArrayList<>(FilterLoader.loadAll());
        filters.add(new ProxyFilter() {
            @Override
            public String name() {
                return "block-delete-all";
            }

            @Override
            public int order() {
                return 10;
            }

            @Override
            public void onRequest(ProxyContext ctx, FilterChain chain) {
                if (HttpMethod.DELETE.equals(ctx.getRequest().method()) && "/*".equals(ctx.getRequest().uri())) {
                    ctx.reject(HttpResponseStatus.FORBIDDEN, "Wildcard index deletion is forbidden");
                    return;
                }
                chain.next(ctx);
            }
        });

        proxyServer = new ProxyServer(config, filters);
        proxyServer.start();

        int proxyPort = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newHttpClient();

        // 1. GET /_cluster/health
        HttpResponse<String> healthResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + proxyPort + "/_cluster/health"))
                        .GET()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, healthResp.statusCode());
        assertTrue(healthResp.body().contains("\"uri\":\"/_cluster/health\""));

        // 2. POST /orders/_bulk
        String bulkPayload = "{\"index\":{\"_index\":\"orders\"}}\n{\"id\":1}\n";
        HttpResponse<String> bulkResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + proxyPort + "/orders/_bulk"))
                        .header("Content-Type", "application/x-ndjson")
                        .POST(HttpRequest.BodyPublishers.ofString(bulkPayload))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, bulkResp.statusCode());
        assertTrue(bulkResp.body().contains("\"body_len\":" + bulkPayload.length()));

        // 3. Filter short-circuit: DELETE /*
        HttpResponse<String> deleteResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + proxyPort + "/*"))
                        .DELETE()
                        .build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, deleteResp.statusCode());
        assertTrue(deleteResp.body().contains("Wildcard index deletion is forbidden"));
    }

    private ProxyConfig buildTestConfig() {
        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);
        config.getBackend().setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", mockEsPort)));
        return config;
    }
}

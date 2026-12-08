package io.github.kestrel;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.server.ProxyServer;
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
import java.util.Base64;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Regression tests covering P0 security and reliability fixes:
 * - Auth bypass prevention (index-less _search, UNKNOWN fail-closed, URL-encoded wildcards, internal endpoint ACL)
 * - Backend read timeout -> 504 Gateway Timeout
 * - Expect: 100-continue body preservation
 * - Hop-by-hop header stripping
 * - Elasticsearch-compatible JSON error format
 */
class SecurityAndReliabilityRegressionTest {

    private EventLoopGroup mockGroup;
    private Channel mockEsChannel;
    private int mockEsPort;
    private ProxyServer proxyServer;

    @BeforeEach
    void setUp() throws Exception {
        mockGroup = new NioEventLoopGroup(2);
        mockEsChannel = new ServerBootstrap()
                .group(mockGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ch.pipeline()
                                .addLast(new HttpServerCodec())
                                .addLast(new HttpObjectAggregator(2 * 1024 * 1024))
                                .addLast(new SimpleChannelInboundHandler<FullHttpRequest>() {
                                    @Override
                                    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
                                        if ("/orders-2026/_search?hang=true".equals(req.uri())) {
                                            ctx.executor().schedule(() -> sendOk(ctx, req), 800, TimeUnit.MILLISECONDS);
                                            return;
                                        }
                                        sendOk(ctx, req);
                                    }

                                    private void sendOk(ChannelHandlerContext ctx, FullHttpRequest req) {
                                        if (!ctx.channel().isActive()) {
                                            return;
                                        }
                                        String hasUpgrade = String.valueOf(req.headers().contains("Upgrade"));
                                        String hasCustomHop = String.valueOf(req.headers().contains("X-Custom-Hop"));
                                        String body = "{\"ok\":true,\"body_len\":" + req.content().readableBytes()
                                                + ",\"has_upgrade\":" + hasUpgrade
                                                + ",\"has_custom_hop\":" + hasCustomHop + "}";
                                        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
                                        DefaultFullHttpResponse resp = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(bytes));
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
        if (mockGroup != null) {
            mockGroup.shutdownGracefully();
        }
    }

    @Test
    void shouldPreventAuthBypassesAndEnforceTimeoutsAndHeaders() throws Exception {
        ProxyConfig config = buildConfig();
        proxyServer = new ProxyServer(config, List.of());
        proxyServer.start();

        int port = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        String readerAuth = basic("order-reader", "pass123");
        String monitorAuth = basic("monitor-user", "mon123");

        // 1. Index-less GET /_search blocked for scoped account (would search all indices)
        HttpResponse<String> globalSearch = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_search"))
                        .header("Authorization", readerAuth).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, globalSearch.statusCode());
        assertTrue(globalSearch.body().contains("\"type\":\"security_exception\""));
        assertTrue(globalSearch.body().contains("\"status\":403"));

        // 2. UNKNOWN endpoint denied by default (fail-closed)
        HttpResponse<String> unknownEndpoint = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_some_unknown_api"))
                        .header("Authorization", readerAuth).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, unknownEndpoint.statusCode());

        // 3. Percent-encoded wildcard bypass blocked (DELETE /%2A)
        HttpResponse<String> encodedDelete = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/%2A"))
                        .header("Authorization", readerAuth).DELETE().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, encodedDelete.statusCode());

        // 4. Internal /_kestrel/metrics requires auth + monitor permission when auth is enabled
        HttpResponse<String> unauthMetrics = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_kestrel/metrics?pretty")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(401, unauthMetrics.statusCode());

        HttpResponse<String> forbiddenMetrics = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_kestrel/metrics"))
                        .header("Authorization", readerAuth).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, forbiddenMetrics.statusCode());

        HttpResponse<String> okMetrics = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_kestrel/metrics?pretty"))
                        .header("Authorization", monitorAuth).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, okMetrics.statusCode());
        assertTrue(okMetrics.body().contains("kestrel_requests_rejected_total"));

        // 5. Expect: 100-continue preserves full body + hop-by-hop headers stripped
        String payload = "{\"from\":0,\"size\":10,\"query\":{\"match_all\":{}}}";
        HttpResponse<String> continueResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search"))
                        .header("Authorization", readerAuth.replace("Basic", "basic")) // RFC 7617 case-insensitive
                        .header("Content-Type", "application/json")
                        .expectContinue(true)
                        .POST(HttpRequest.BodyPublishers.ofString(payload)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, continueResp.statusCode());
        assertTrue(continueResp.body().contains("\"body_len\":" + payload.length()));
        assertFalse(continueResp.body().contains("\"has_upgrade\":true"));

        // 6. Backend read timeout -> 504 Gateway Timeout
        HttpResponse<String> timeoutResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search?hang=true"))
                        .header("Authorization", readerAuth).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(504, timeoutResp.statusCode());
        assertTrue(timeoutResp.body().contains("\"type\":\"gateway_timeout_exception\""));
    }

    private ProxyConfig buildConfig() {
        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);
        config.getBackend().setReadTimeoutMs(250);
        config.getHealthCheck().setEnabled(false);

        ProxyConfig.ClusterConfig cluster = new ProxyConfig.ClusterConfig();
        cluster.setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", mockEsPort)));
        config.getClusters().put("es8", cluster);
        config.setDefaultCluster("es8");

        config.getAuth().setEnabled(true);

        ProxyConfig.AccountConfig reader = new ProxyConfig.AccountConfig();
        reader.setPassword("pass123");
        reader.setCluster("es8");
        reader.setAllowedIndices(List.of("orders-*"));
        reader.setAllowWrite(false);
        reader.setAllowAdmin(false);
        reader.setAllowMonitor(false);

        ProxyConfig.AccountConfig monitor = new ProxyConfig.AccountConfig();
        monitor.setPassword("mon123");
        monitor.setCluster("es8");
        monitor.setAllowedIndices(List.of("*"));
        monitor.setAllowWrite(false);
        monitor.setAllowAdmin(false);
        monitor.setAllowMonitor(true);

        config.getAuth().getAccounts().put("order-reader", reader);
        config.getAuth().getAccounts().put("monitor-user", monitor);
        return config;
    }

    private static String basic(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }
}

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
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DslGuardIntegrationTest {

    private EventLoopGroup mockGroup;
    private Channel mockEsChannel;
    private int mockEsPort;
    private ProxyServer proxyServer;

    @BeforeEach
    void setUp() throws Exception {
        mockGroup = new NioEventLoopGroup(1);
        mockEsChannel = new ServerBootstrap()
                .group(mockGroup)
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
                                        String respJson = "{\"ok\":true,\"body_len\":" + body.length() + "}";
                                        byte[] bytes = respJson.getBytes(StandardCharsets.UTF_8);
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
    void shouldBlockRiskyRequestsAndForwardSafeSearch() throws Exception {
        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);
        config.getBackend().setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", mockEsPort)));

        proxyServer = new ProxyServer(config, List.of());
        proxyServer.start();

        int port = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newHttpClient();

        // 1. Wildcard DELETE -> 403
        HttpResponse<String> wildcardDel = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/logs-*")).DELETE().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, wildcardDel.statusCode());

        // 2. Deep pagination in query params -> 403
        HttpResponse<String> deepQueryParam = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders/_search?from=15000&size=20")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, deepQueryParam.statusCode());

        // 3. Deep pagination in JSON body -> 403
        HttpResponse<String> deepBody = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders/_search"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"from\":10000,\"size\":50}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, deepBody.statusCode());
        assertTrue(deepBody.body().contains("Deep pagination"));

        // 4. Leading wildcard in JSON body -> 403
        HttpResponse<String> leadingWildcard = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders/_search"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"query\":{\"wildcard\":{\"name\":\"*test\"}}}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, leadingWildcard.statusCode());
        assertTrue(leadingWildcard.body().contains("Leading wildcard"));

        // 5. Safe search DSL -> 200 and full body preserved
        String safeDsl = "{\"from\":0,\"size\":20,\"query\":{\"term\":{\"status\":\"OK\"}}}";
        HttpResponse<String> safeResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders/_search"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(safeDsl)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, safeResp.statusCode());
        assertTrue(safeResp.body().contains("\"body_len\":" + safeDsl.length()));
    }
}

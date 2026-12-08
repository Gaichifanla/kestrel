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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BulkGuardIntegrationTest {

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
                                        String respJson = "{\"errors\":false,\"bytes\":" + req.content().readableBytes() + "}";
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
    void shouldEnforcePerItemIndexAuthOnGlobalBulkRequests() throws Exception {
        ProxyConfig config = buildConfig();
        proxyServer = new ProxyServer(config, List.of());
        proxyServer.start();

        int port = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newHttpClient();
        String auth = "Basic " + Base64.getEncoder().encodeToString("order-writer:pass123".getBytes(StandardCharsets.UTF_8));

        // 1. Authorized global /_bulk -> 200
        String validBulk = """
                {"index":{"_index":"orders-2026","_id":"1"}}
                {"amount":100}
                {"delete":{"_index":"orders-2026","_id":"2"}}
                """;
        HttpResponse<String> okResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_bulk"))
                        .header("Authorization", auth)
                        .header("Content-Type", "application/x-ndjson")
                        .POST(HttpRequest.BodyPublishers.ofString(validBulk)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, okResp.statusCode());
        assertTrue(okResp.body().contains("\"errors\":false"));

        // 2. Global /_bulk sneaking in an unauthorized index -> 403
        String evilBulk = """
                {"index":{"_index":"orders-2026","_id":"1"}}
                {"amount":100}
                {"index":{"_index":"hr-salary","_id":"9"}}
                {"salary":999999}
                """;
        HttpResponse<String> blockedResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_bulk"))
                        .header("Authorization", auth)
                        .header("Content-Type", "application/x-ndjson")
                        .POST(HttpRequest.BodyPublishers.ofString(evilBulk)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, blockedResp.statusCode());
        assertTrue(blockedResp.body().contains("hr-salary"));
    }

    private ProxyConfig buildConfig() {
        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);
        config.setDefaultCluster("order-es");

        ProxyConfig.ClusterConfig cluster = new ProxyConfig.ClusterConfig();
        cluster.setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", mockEsPort)));
        config.getClusters().put("order-es", cluster);

        config.getAuth().setEnabled(true);
        ProxyConfig.AccountConfig writer = new ProxyConfig.AccountConfig();
        writer.setPassword("pass123");
        writer.setCluster("order-es");
        writer.setAllowedIndices(List.of("orders-*"));
        writer.setAllowWrite(true);
        writer.setAllowAdmin(false);
        config.getAuth().getAccounts().put("order-writer", writer);
        return config;
    }
}

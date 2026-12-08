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

class ClusterRoutingAndAuthTest {

    private EventLoopGroup mockGroup;
    private Channel orderEsChannel;
    private Channel logEsChannel;
    private int orderEsPort;
    private int logEsPort;
    private ProxyServer proxyServer;

    @BeforeEach
    void setUp() throws Exception {
        mockGroup = new NioEventLoopGroup(2);
        orderEsChannel = startMockEs("order-es8");
        orderEsPort = ((InetSocketAddress) orderEsChannel.localAddress()).getPort();
        logEsChannel = startMockEs("log-es7");
        logEsPort = ((InetSocketAddress) logEsChannel.localAddress()).getPort();
    }

    @AfterEach
    void tearDown() {
        if (proxyServer != null) {
            proxyServer.shutdown();
        }
        if (orderEsChannel != null) {
            orderEsChannel.close();
        }
        if (logEsChannel != null) {
            logEsChannel.close();
        }
        if (mockGroup != null) {
            mockGroup.shutdownGracefully();
        }
    }

    @Test
    void shouldAuthenticateAuthorizeAndRouteAcrossClusters() throws Exception {
        ProxyConfig config = buildMultiClusterConfig();
        proxyServer = new ProxyServer(config, List.of());
        proxyServer.start();

        int port = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newHttpClient();

        // 1. Missing credentials -> 401 + WWW-Authenticate
        HttpResponse<String> noAuth = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(401, noAuth.statusCode());
        assertTrue(noAuth.headers().firstValue("WWW-Authenticate").orElse("").contains("Basic"));

        // 2. Wrong password -> 401
        HttpResponse<String> wrongPwd = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search"))
                        .header("Authorization", basic("order-reader", "wrong"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(401, wrongPwd.statusCode());

        // 3. order-reader searches orders-2026 -> routed to order-es8 with backend credentials replaced
        HttpResponse<String> okOrderSearch = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search"))
                        .header("Authorization", basic("order-reader", "reader123"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, okOrderSearch.statusCode());
        assertTrue(okOrderSearch.body().contains("\"cluster\":\"order-es8\""));
        assertTrue(okOrderSearch.body().contains("\"received_auth\":\"" + basic("es_internal", "es_secret") + "\""));

        // 4. order-reader attempts write -> 403
        HttpResponse<String> forbiddenWrite = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_doc/1"))
                        .header("Authorization", basic("order-reader", "reader123"))
                        .PUT(HttpRequest.BodyPublishers.ofString("{\"id\":1}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, forbiddenWrite.statusCode());

        // 5. order-reader attempts unauthorized index -> 403
        HttpResponse<String> forbiddenIndex = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/logs-2026/_search"))
                        .header("Authorization", basic("order-reader", "reader123"))
                        .GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, forbiddenIndex.statusCode());

        // 6. log-writer writes to logs-2026 -> routed to log-es7 with frontend Authorization stripped
        HttpResponse<String> okLogWrite = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/logs-2026/_doc/1"))
                        .header("Authorization", basic("log-writer", "writer123"))
                        .PUT(HttpRequest.BodyPublishers.ofString("{\"msg\":\"hello\"}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, okLogWrite.statusCode());
        assertTrue(okLogWrite.body().contains("\"cluster\":\"log-es7\""));
        assertTrue(okLogWrite.body().contains("\"received_auth\":\"\""));

        // 7. log-writer attempts admin DELETE index -> 403 (allowAdmin=false)
        HttpResponse<String> forbiddenAdmin = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/logs-2026"))
                        .header("Authorization", basic("log-writer", "writer123"))
                        .DELETE().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, forbiddenAdmin.statusCode());
    }

    private Channel startMockEs(String clusterLabel) throws InterruptedException {
        return new ServerBootstrap()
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
                                        String auth = req.headers().get(HttpHeaderNames.AUTHORIZATION, "");
                                        String body = "{\"cluster\":\"" + clusterLabel + "\",\"received_auth\":\"" + auth + "\"}";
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
    }

    private ProxyConfig buildMultiClusterConfig() {
        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);
        config.setDefaultCluster("order-es8");

        ProxyConfig.ClusterConfig orderCluster = new ProxyConfig.ClusterConfig();
        orderCluster.setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", orderEsPort)));
        orderCluster.setUsername("es_internal");
        orderCluster.setPassword("es_secret");

        ProxyConfig.ClusterConfig logCluster = new ProxyConfig.ClusterConfig();
        logCluster.setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", logEsPort)));

        config.getClusters().put("order-es8", orderCluster);
        config.getClusters().put("log-es7", logCluster);

        config.getAuth().setEnabled(true);

        ProxyConfig.AccountConfig reader = new ProxyConfig.AccountConfig();
        reader.setPassword("reader123");
        reader.setCluster("order-es8");
        reader.setAllowedIndices(List.of("orders-*"));
        reader.setAllowWrite(false);
        reader.setAllowAdmin(false);

        ProxyConfig.AccountConfig writer = new ProxyConfig.AccountConfig();
        writer.setPassword("writer123");
        writer.setCluster("log-es7");
        writer.setAllowedIndices(List.of("logs-*"));
        writer.setAllowWrite(true);
        writer.setAllowAdmin(false);

        config.getAuth().getAccounts().put("order-reader", reader);
        config.getAuth().getAccounts().put("log-writer", writer);
        return config;
    }

    private static String basic(String user, String password) {
        String raw = user + ":" + password;
        return "Basic " + Base64.getEncoder().encodeToString(raw.getBytes(StandardCharsets.UTF_8));
    }
}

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

class ObservabilityAndHealthIntegrationTest {

    private EventLoopGroup mockGroup;
    private Channel healthyEsChannel;
    private int healthyEsPort;
    private ProxyServer proxyServer;

    @BeforeEach
    void setUp() throws Exception {
        mockGroup = new NioEventLoopGroup(1);
        healthyEsChannel = new ServerBootstrap()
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
                                    protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) throws Exception {
                                        if ("/slow/_search".equals(req.uri())) {
                                            Thread.sleep(60);
                                        }
                                        String body = "{\"name\":\"node-1\",\"version\":{\"number\":\"8.15.0\"}}";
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
        healthyEsPort = ((InetSocketAddress) healthyEsChannel.localAddress()).getPort();
    }

    @AfterEach
    void tearDown() {
        if (proxyServer != null) {
            proxyServer.shutdown();
        }
        if (healthyEsChannel != null) {
            healthyEsChannel.close();
        }
        if (mockGroup != null) {
            mockGroup.shutdownGracefully();
        }
    }

    @Test
    void shouldExposeHealthVersionMetricsAndSlowQueryAudit() throws Exception {
        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);
        config.setDefaultCluster("es8-prod");

        ProxyConfig.ClusterConfig cluster = new ProxyConfig.ClusterConfig();
        cluster.setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", healthyEsPort)));
        config.getClusters().put("es8-prod", cluster);

        config.getObservability().setSlowQueryThresholdMs(30);
        config.getObservability().setMetricsEnabled(true);
        config.getHealthCheck().setEnabled(true);
        config.getHealthCheck().setIntervalMs(1000);
        config.getHealthCheck().setUnhealthyThreshold(1);

        proxyServer = new ProxyServer(config, List.of());
        proxyServer.start();

        // Allow initial GET / health probe to detect ES version
        Thread.sleep(250);

        int port = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newHttpClient();

        // 1. Check /_kestrel/health contains detected ES 8.15.0 version
        HttpResponse<String> healthResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_kestrel/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, healthResp.statusCode());
        assertTrue(healthResp.body().contains("\"version\":\"8.15.0\""));
        assertTrue(healthResp.body().contains("\"healthy\":true"));

        // 2. Trigger a slow search query
        HttpResponse<String> slowResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/slow/_search")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, slowResp.statusCode());

        // 3. Trigger a rejected request (DELETE /*)
        HttpResponse<String> rejectedResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/*")).DELETE().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, rejectedResp.statusCode());

        // 4. Verify /_kestrel/metrics exposes Prometheus metrics
        HttpResponse<String> metricsResp = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_kestrel/metrics")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, metricsResp.statusCode());
        String body = metricsResp.body();
        assertTrue(body.contains("kestrel_requests_total{cluster=\"es8-prod\",action=\"SEARCH\",status=\"200\"} 1"));
        assertTrue(body.contains("kestrel_slow_queries_total{cluster=\"es8-prod\"} 1"));
        assertTrue(body.contains("kestrel_requests_rejected_total{status=\"403\"} 1"));
        assertTrue(body.contains("kestrel_backend_node_up{cluster=\"es8-prod\",node=\"127.0.0.1:" + healthyEsPort + "\"} 1"));
    }
}

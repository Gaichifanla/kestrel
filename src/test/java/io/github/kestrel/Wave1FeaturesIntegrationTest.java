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
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Base64;
import java.util.List;
import java.util.zip.GZIPOutputStream;
import javax.net.ssl.KeyManagerFactory;
import io.netty.channel.ChannelPipeline;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end verification of Wave 1 features & fixes:
 * - Gzip-encoded _search & _bulk inspection (anti-bypass) + 415 on unsupported encodings
 * - Query param numeric overflow protection
 * - Lock-free per-account QPS rate limiting (429 + Retry-After)
 * - Backend TLS/HTTPS forwarding and HTTPS health/version probing
 */
class Wave1FeaturesIntegrationTest {

    private EventLoopGroup mockGroup;
    private Channel mockEsChannel;
    private ProxyServer proxyServer;

    @AfterEach
    void tearDown() {
        if (proxyServer != null) {
            proxyServer.shutdown();
        }
        if (mockEsChannel != null) {
            mockEsChannel.close();
        }
        if (mockGroup != null) {
            mockGroup.shutdownGracefully().syncUninterruptibly();
        }
    }

    @Test
    void shouldInspectGzipBodiesBlockQueryOverflowAndEnforceRateLimit() throws Exception {
        mockGroup = new NioEventLoopGroup(1);
        mockEsChannel = startMockEs(null);
        int esPort = ((InetSocketAddress) mockEsChannel.localAddress()).getPort();

        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);
        config.getHealthCheck().setEnabled(false);

        ProxyConfig.ClusterConfig cluster = new ProxyConfig.ClusterConfig();
        cluster.setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", esPort)));
        config.getClusters().put("es8", cluster);
        config.setDefaultCluster("es8");

        config.getAuth().setEnabled(true);
        ProxyConfig.AccountConfig writer = new ProxyConfig.AccountConfig();
        writer.setPassword("pass");
        writer.setCluster("es8");
        writer.setAllowedIndices(List.of("orders-*"));
        writer.setAllowWrite(true);
        writer.setAllowAdmin(false);
        writer.setRateLimitQps(0);
        config.getAuth().getAccounts().put("order-writer", writer);

        ProxyConfig.AccountConfig limited = new ProxyConfig.AccountConfig();
        limited.setPassword("pass");
        limited.setCluster("es8");
        limited.setAllowedIndices(List.of("orders-*"));
        limited.setAllowWrite(false);
        limited.setRateLimitQps(2);
        config.getAuth().getAccounts().put("limited-user", limited);
        config.getRateLimit().setBurstMultiplier(1.0);

        proxyServer = new ProxyServer(config, List.of());
        proxyServer.start();

        int port = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        String writerAuth = basic("order-writer", "pass");
        String limitedAuth = basic("limited-user", "pass");

        // 1. Gzip-encoded leading wildcard _search -> blocked with 403 (anti-bypass)
        byte[] evilSearchGz = gzip("{\"query\":{\"wildcard\":{\"name\":\"*secret\"}}}");
        HttpResponse<String> blockedSearchGz = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search"))
                        .header("Authorization", writerAuth)
                        .header("Content-Type", "application/json")
                        .header("Content-Encoding", "gzip")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(evilSearchGz)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, blockedSearchGz.statusCode());
        assertTrue(blockedSearchGz.body().contains("Leading wildcard"));

        // 2. Gzip-encoded safe _search -> forwarded intact (200)
        byte[] safeSearchGz = gzip("{\"from\":0,\"size\":10,\"query\":{\"match_all\":{}}}");
        HttpResponse<String> okSearchGz = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search"))
                        .header("Authorization", writerAuth)
                        .header("Content-Type", "application/json")
                        .header("Content-Encoding", "gzip")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(safeSearchGz)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, okSearchGz.statusCode());
        assertTrue(okSearchGz.body().contains("\"body_len\":" + safeSearchGz.length));

        // 3. Gzip-encoded global /_bulk sneaking in unauthorized index -> blocked with 403
        byte[] evilBulkGz = gzip("{\"index\":{\"_index\":\"orders-2026\",\"_id\":\"1\"}}\n{\"a\":1}\n{\"index\":{\"_index\":\"hr-secret\",\"_id\":\"2\"}}\n{\"b\":2}\n");
        HttpResponse<String> blockedBulkGz = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_bulk"))
                        .header("Authorization", writerAuth)
                        .header("Content-Type", "application/x-ndjson")
                        .header("Content-Encoding", "gzip")
                        .POST(HttpRequest.BodyPublishers.ofByteArray(evilBulkGz)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, blockedBulkGz.statusCode());
        assertTrue(blockedBulkGz.body().contains("hr-secret"));

        // 4. Unsupported Content-Encoding on inspected request -> 415
        HttpResponse<String> unsupportedEnc = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search"))
                        .header("Authorization", writerAuth)
                        .header("Content-Encoding", "br")
                        .POST(HttpRequest.BodyPublishers.ofString("{}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(415, unsupportedEnc.statusCode());

        // 5. Query param numeric overflow -> blocked with 403
        HttpResponse<String> overflowQuery = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search?size=999999999999999999999"))
                        .header("Authorization", writerAuth).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(403, overflowQuery.statusCode());

        // 6. Per-account rate limit (2 QPS, burst=2) -> 3rd rapid request returns 429 + Retry-After
        int rejected429 = 0;
        for (int i = 0; i < 4; i++) {
            HttpResponse<String> resp = client.send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders-2026/_search"))
                            .header("Authorization", limitedAuth).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            if (resp.statusCode() == 429) {
                rejected429++;
                assertEquals("1", resp.headers().firstValue("Retry-After").orElse(""));
                assertTrue(resp.body().contains("es_rejected_execution_exception"));
            }
        }
        assertTrue(rejected429 >= 1, "Expected at least one 429 rate-limited response");
    }

    @Test
    void shouldForwardAndHealthProbeTlsBackend(@TempDir Path tempDir) throws Exception {
        // Generate an ephemeral self-signed PKCS12 keystore via JDK keytool for testing
        File ksFile = tempDir.resolve("es-test.p12").toFile();
        String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
        Process proc = new ProcessBuilder(
                keytool, "-genkeypair", "-alias", "es", "-keyalg", "RSA", "-keysize", "2048",
                "-storetype", "PKCS12", "-keystore", ksFile.getAbsolutePath(),
                "-storepass", "changeit", "-validity", "1",
                "-dname", "CN=127.0.0.1", "-ext", "SAN=IP:127.0.0.1"
        ).redirectErrorStream(true).start();
        assertEquals(0, proc.waitFor(), "keytool failed to generate test keystore");

        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(ksFile.toPath())) {
            ks.load(in, "changeit".toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, "changeit".toCharArray());
        SslContext serverSsl = SslContextBuilder.forServer(kmf).build();

        mockGroup = new NioEventLoopGroup(1);
        mockEsChannel = startMockEs(serverSsl);
        int tlsEsPort = ((InetSocketAddress) mockEsChannel.localAddress()).getPort();

        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(2);

        ProxyConfig.ClusterConfig tlsCluster = new ProxyConfig.ClusterConfig();
        tlsCluster.setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", tlsEsPort)));
        tlsCluster.getTls().setEnabled(true);
        tlsCluster.getTls().setInsecureSkipVerify(true);
        config.getClusters().put("es8-tls", tlsCluster);
        config.setDefaultCluster("es8-tls");

        config.getHealthCheck().setEnabled(true);
        config.getHealthCheck().setIntervalMs(1000);

        proxyServer = new ProxyServer(config, List.of());
        proxyServer.start();
        Thread.sleep(300);

        int port = proxyServer.getBoundPort();
        HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

        // 1. HTTPS health probe detected ES 8.16.0
        HttpResponse<String> health = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/_kestrel/health")).GET().build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, health.statusCode());
        assertTrue(health.body().contains("\"version\":\"8.16.0\""));

        // 2. Proxy transparently forwards HTTP client request over TLS to HTTPS backend
        HttpResponse<String> search = client.send(
                HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/orders/_search"))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString("{\"size\":5}")).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, search.statusCode());
        assertTrue(search.body().contains("\"tls_backend\":true"));
    }

    private Channel startMockEs(SslContext sslContext) throws InterruptedException {
        return new ServerBootstrap()
                .group(mockGroup)
                .channel(NioServerSocketChannel.class)
                .childHandler(new ChannelInitializer<SocketChannel>() {
                    @Override
                    protected void initChannel(SocketChannel ch) {
                        ChannelPipeline p = ch.pipeline();
                        if (sslContext != null) {
                            p.addLast(sslContext.newHandler(ch.alloc()));
                        }
                        p.addLast(new HttpServerCodec());
                        p.addLast(new HttpObjectAggregator(2 * 1024 * 1024));
                        p.addLast(new SimpleChannelInboundHandler<FullHttpRequest>() {
                            @Override
                            protected void channelRead0(ChannelHandlerContext ctx, FullHttpRequest req) {
                                String body = "{\"ok\":true,\"tls_backend\":" + (sslContext != null)
                                        + ",\"body_len\":" + req.content().readableBytes()
                                        + ",\"version\":{\"number\":\"8.16.0\"}}";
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

    private static byte[] gzip(String text) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
            gz.write(text.getBytes(StandardCharsets.UTF_8));
        }
        return baos.toByteArray();
    }

    private static String basic(String user, String password) {
        return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes(StandardCharsets.UTF_8));
    }
}

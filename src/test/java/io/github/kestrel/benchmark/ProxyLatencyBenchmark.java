package io.github.kestrel.benchmark;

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

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Self-contained latency & throughput benchmark comparing direct backend calls vs. routing through Kestrel.
 * Run directly from IntelliJ IDEA to measure added proxy overhead on your machine.
 */
public class ProxyLatencyBenchmark {

    private static final int CONCURRENCY = 32;
    private static final int WARMUP_REQUESTS = 1_000;
    private static final int MEASURED_REQUESTS = 10_000;
    private static final String SEARCH_DSL = "{\"from\":0,\"size\":20,\"query\":{\"term\":{\"status\":\"PAID\"}}}";

    public static void main(String[] args) throws Exception {
        EventLoopGroup mockGroup = new NioEventLoopGroup(4);
        Channel mockEs = startFastMockEs(mockGroup);
        int mockEsPort = ((InetSocketAddress) mockEs.localAddress()).getPort();

        ProxyConfig config = new ProxyConfig();
        config.getServer().setHost("127.0.0.1");
        config.getServer().setPort(0);
        config.getServer().setBossThreads(1);
        config.getServer().setWorkerThreads(4);
        config.getBackend().setNodes(List.of(new ProxyConfig.NodeConfig("127.0.0.1", mockEsPort)));
        config.getHealthCheck().setEnabled(false);

        ProxyServer proxy = new ProxyServer(config, List.of());
        proxy.start();
        int proxyPort = proxy.getBoundPort();

        try {
            HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
            URI directUri = URI.create("http://127.0.0.1:" + mockEsPort + "/orders/_search");
            URI proxyUri = URI.create("http://127.0.0.1:" + proxyPort + "/orders/_search");

            System.out.println("Warming up...");
            runLoad(client, directUri, WARMUP_REQUESTS);
            runLoad(client, proxyUri, WARMUP_REQUESTS);

            System.out.println("Running benchmark (" + MEASURED_REQUESTS + " requests, concurrency=" + CONCURRENCY + ")...");
            BenchResult direct = runLoad(client, directUri, MEASURED_REQUESTS);
            BenchResult viaProxy = runLoad(client, proxyUri, MEASURED_REQUESTS);

            System.out.println("\n==================== Kestrel Latency Benchmark ====================");
            System.out.printf("%-14s | %10s | %8s | %8s | %8s | %8s%n", "Mode", "QPS", "Avg(ms)", "P50(ms)", "P95(ms)", "P99(ms)");
            System.out.println("-------------------------------------------------------------------");
            printRow("Direct ES", direct);
            printRow("Via Kestrel", viaProxy);
            System.out.println("-------------------------------------------------------------------");
            System.out.printf("Added Overhead | Avg: +%.2f ms | P50: +%.2f ms | P99: +%.2f ms%n",
                    viaProxy.avgMs - direct.avgMs, viaProxy.p50Ms - direct.p50Ms, viaProxy.p99Ms - direct.p99Ms);
        } finally {
            proxy.shutdown();
            mockEs.close();
            mockGroup.shutdownGracefully();
        }
    }

    private record BenchResult(double qps, double avgMs, double p50Ms, double p95Ms, double p99Ms) {
    }

    private static BenchResult runLoad(HttpClient client, URI uri, int totalRequests) throws Exception {
        long[] latenciesNanos = new long[totalRequests];
        int perWorker = totalRequests / CONCURRENCY;
        CountDownLatch latch = new CountDownLatch(CONCURRENCY);

        long startAll = System.nanoTime();
        try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int w = 0; w < CONCURRENCY; w++) {
                int workerIdx = w;
                executor.submit(() -> {
                    try {
                        HttpRequest req = HttpRequest.newBuilder(uri)
                                .header("Content-Type", "application/json")
                                .POST(HttpRequest.BodyPublishers.ofString(SEARCH_DSL))
                                .build();
                        int base = workerIdx * perWorker;
                        for (int i = 0; i < perWorker; i++) {
                            long t0 = System.nanoTime();
                            HttpResponse<byte[]> resp = client.send(req, HttpResponse.BodyHandlers.ofByteArray());
                            long t1 = System.nanoTime();
                            if (resp.statusCode() != 200) {
                                throw new IllegalStateException("Unexpected status: " + resp.statusCode());
                            }
                            latenciesNanos[base + i] = t1 - t0;
                        }
                    } catch (Exception e) {
                        e.printStackTrace();
                    } finally {
                        latch.countDown();
                    }
                });
            }
            latch.await();
        }
        long elapsedAllNanos = System.nanoTime() - startAll;

        int executed = perWorker * CONCURRENCY;
        long[] valid = Arrays.copyOf(latenciesNanos, executed);
        Arrays.sort(valid);

        long sum = 0;
        for (long v : valid) {
            sum += v;
        }
        double qps = executed / (elapsedAllNanos / 1_000_000_000.0);
        double avgMs = (sum / (double) executed) / 1_000_000.0;
        double p50Ms = valid[(int) (executed * 0.50)] / 1_000_000.0;
        double p95Ms = valid[(int) (executed * 0.95)] / 1_000_000.0;
        double p99Ms = valid[(int) (executed * 0.99)] / 1_000_000.0;
        return new BenchResult(qps, avgMs, p50Ms, p95Ms, p99Ms);
    }

    private static void printRow(String label, BenchResult r) {
        System.out.printf("%-14s | %10.1f | %8.2f | %8.2f | %8.2f | %8.2f%n", label, r.qps, r.avgMs, r.p50Ms, r.p95Ms, r.p99Ms);
    }

    private static Channel startFastMockEs(EventLoopGroup group) throws InterruptedException {
        byte[] staticResp = "{\"took\":1,\"hits\":{\"total\":{\"value\":10},\"hits\":[]}}".getBytes(StandardCharsets.UTF_8);
        return new ServerBootstrap()
                .group(group)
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
                                        DefaultFullHttpResponse resp = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.OK, Unpooled.wrappedBuffer(staticResp));
                                        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json");
                                        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, staticResp.length);
                                        ctx.writeAndFlush(resp);
                                    }
                                });
                    }
                })
                .bind("127.0.0.1", 0)
                .sync()
                .channel();
    }
}

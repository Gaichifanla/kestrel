package io.github.kestrel.core.proxy;

import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.observability.ProxyMetrics;
import io.github.kestrel.observability.SlowQueryAuditor;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

/**
 * Streams HTTP responses from a backend Elasticsearch node back to the client channel
 * with backpressure control, then returns the backend channel to the pool.
 */
public class ProxyBackendHandler extends SimpleChannelInboundHandler<HttpObject> {

    public static final String HANDLER_NAME = "proxy-backend";
    private static final Logger log = LoggerFactory.getLogger(ProxyBackendHandler.class);

    private final ProxyContext proxyContext;
    private final boolean clientKeepAlive;
    private final ProxyMetrics metrics;
    private final SlowQueryAuditor slowQueryAuditor;
    private final Runnable onCompleted;

    private boolean backendKeepAlive = true;
    private int responseStatusCode = -1;
    private boolean responseStarted = false;
    private boolean completed = false;

    public ProxyBackendHandler(ProxyContext proxyContext, boolean clientKeepAlive, ProxyMetrics metrics, SlowQueryAuditor slowQueryAuditor, Runnable onCompleted) {
        this.proxyContext = proxyContext;
        this.clientKeepAlive = clientKeepAlive;
        this.metrics = metrics;
        this.slowQueryAuditor = slowQueryAuditor;
        this.onCompleted = onCompleted;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, HttpObject msg) {
        Channel inboundChannel = proxyContext.getInboundChannel();
        if (!inboundChannel.isActive()) {
            ctx.channel().close();
            finishOnce(ctx);
            return;
        }

        if (msg instanceof HttpResponse response) {
            responseStarted = true;
            responseStatusCode = response.status().code();
            backendKeepAlive = HttpUtil.isKeepAlive(response);
            HttpUtil.setKeepAlive(response, clientKeepAlive);
            inboundChannel.write(ReferenceCountUtil.retain(response));
        }

        if (msg instanceof HttpContent content) {
            boolean isLast = content instanceof LastHttpContent;
            if (isLast) {
                var future = inboundChannel.writeAndFlush(ReferenceCountUtil.retain(content));
                if (!clientKeepAlive) {
                    future.addListener(ChannelFutureListener.CLOSE);
                }
                double elapsedMs = proxyContext.elapsedMillis();
                String user = proxyContext.getPrincipal() != null ? proxyContext.getPrincipal().username() : "-";
                String cluster = proxyContext.getTarget() != null ? proxyContext.getTarget().clusterName() : "-";
                String action = proxyContext.getDescriptor().action().name();

                if (metrics != null) {
                    metrics.recordRequest(cluster, action, responseStatusCode, elapsedMs);
                }
                if (slowQueryAuditor != null) {
                    boolean isSlow = slowQueryAuditor.recordIfSlow(new SlowQueryAuditor.SlowQueryEvent(
                            proxyContext.getRequestId(), user, cluster, proxyContext.getTargetNode().address(),
                            proxyContext.getRequest().method().name(), proxyContext.getRequest().uri(), action, responseStatusCode, elapsedMs));
                    if (isSlow && metrics != null) {
                        metrics.recordSlowQuery(cluster);
                    }
                }
                if (log.isInfoEnabled()) {
                    String costMs = String.format("%.2f", elapsedMs);
                    log.info("reqId={} user={} cluster={} backend={} method={} uri={} action={} status={} costMs={}", proxyContext.getRequestId(), user, cluster, proxyContext.getTargetNode().address(), proxyContext.getRequest().method(), proxyContext.getRequest().uri(), action, responseStatusCode, costMs);
                }
                if (!backendKeepAlive) {
                    ctx.channel().close();
                }
                finishOnce(ctx);
            } else {
                inboundChannel.write(ReferenceCountUtil.retain(content));
                if (!inboundChannel.isWritable()) {
                    ctx.channel().config().setAutoRead(false);
                }
            }
        }
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
        Channel inboundChannel = proxyContext.getInboundChannel();
        if (inboundChannel.isActive()) {
            inboundChannel.flush();
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        Channel inboundChannel = proxyContext.getInboundChannel();
        if (ctx.channel().isWritable() && inboundChannel.isActive()) {
            inboundChannel.config().setAutoRead(true);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (!completed) {
            Channel inboundChannel = proxyContext.getInboundChannel();
            if (inboundChannel.isActive()) {
                if (!responseStarted) {
                    sendBadGateway(inboundChannel, "Backend Elasticsearch connection closed unexpectedly");
                } else {
                    inboundChannel.close();
                }
            }
            finishOnce(ctx);
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Backend error for reqId={} backend={}", proxyContext.getRequestId(), proxyContext.getTargetNode().address(), cause);
        ctx.channel().close();
        if (!completed) {
            Channel inboundChannel = proxyContext.getInboundChannel();
            if (inboundChannel.isActive()) {
                if (!responseStarted) {
                    sendBadGateway(inboundChannel, "Backend error: " + cause.getMessage());
                } else {
                    inboundChannel.close();
                }
            }
            finishOnce(ctx);
        }
    }

    private void finishOnce(ChannelHandlerContext ctx) {
        if (completed) {
            return;
        }
        completed = true;
        ctx.channel().config().setAutoRead(true);
        if (ctx.pipeline().get(HANDLER_NAME) != null) {
            ctx.pipeline().remove(HANDLER_NAME);
        }
        onCompleted.run();
    }

    private void sendBadGateway(Channel inboundChannel, String message) {
        String body = "{\"error\":\"bad_gateway\",\"reason\":\"" + message.replace("\"", "'") + "\"}";
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        DefaultFullHttpResponse resp = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, HttpResponseStatus.BAD_GATEWAY, Unpooled.wrappedBuffer(bytes));
        resp.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=UTF-8");
        resp.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        inboundChannel.writeAndFlush(resp).addListener(ChannelFutureListener.CLOSE);
    }
}

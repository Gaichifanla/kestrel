package io.github.kestrel.core.proxy;

import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.observability.ProxyMetrics;
import io.github.kestrel.observability.SlowQueryAuditor;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpResponse;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpStatusClass;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.ScheduledFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

/**
 * Streams HTTP responses from a backend Elasticsearch node back to the client channel
 * with backpressure control, read timeout enforcement, 1xx handling, and safe pool release.
 */
public class ProxyBackendHandler extends SimpleChannelInboundHandler<HttpObject> {

    public static final String HANDLER_NAME = "proxy-backend";
    private static final Logger log = LoggerFactory.getLogger(ProxyBackendHandler.class);

    private final ProxyContext proxyContext;
    private final boolean clientKeepAlive;
    private final int readTimeoutMs;
    private final ProxyMetrics metrics;
    private final SlowQueryAuditor slowQueryAuditor;
    private final Runnable onCompleted;

    private ScheduledFuture<?> readTimeoutFuture;
    private boolean backendKeepAlive = true;
    private int responseStatusCode = -1;
    private boolean responseStarted = false;
    private boolean ignoringInformational = false;
    private boolean requestFullySent = false;
    private boolean completed = false;

    public ProxyBackendHandler(ProxyContext proxyContext, boolean clientKeepAlive, int readTimeoutMs, ProxyMetrics metrics, SlowQueryAuditor slowQueryAuditor, Runnable onCompleted) {
        this.proxyContext = proxyContext;
        this.clientKeepAlive = clientKeepAlive;
        this.readTimeoutMs = readTimeoutMs;
        this.metrics = metrics;
        this.slowQueryAuditor = slowQueryAuditor;
        this.onCompleted = onCompleted;
    }

    public void markRequestFullySent() {
        this.requestFullySent = true;
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        if (readTimeoutMs > 0) {
            this.readTimeoutFuture = ctx.executor().schedule(() -> onReadTimeout(ctx), readTimeoutMs, TimeUnit.MILLISECONDS);
        }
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
            // Skip 1xx informational responses (e.g. 100 Continue) without completing or releasing the backend channel
            if (response.status().codeClass() == HttpStatusClass.INFORMATIONAL) {
                ignoringInformational = true;
                return;
            }
            ignoringInformational = false;
            responseStarted = true;
            responseStatusCode = response.status().code();
            backendKeepAlive = HttpUtil.isKeepAlive(response);
            HopByHopHeaders.strip(response.headers());
            HttpUtil.setKeepAlive(response, clientKeepAlive);
            inboundChannel.write(ReferenceCountUtil.retain(response));
        }

        if (msg instanceof HttpContent content) {
            if (ignoringInformational) {
                if (content instanceof LastHttpContent) {
                    ignoringInformational = false;
                }
                return;
            }

            boolean isLast = content instanceof LastHttpContent;
            if (isLast) {
                ChannelFuture future = inboundChannel.writeAndFlush(ReferenceCountUtil.retain(content));
                if (!clientKeepAlive || !requestFullySent) {
                    future.addListener(ChannelFutureListener.CLOSE);
                }
                recordObservability();
                // Do not return a half-sent connection to the pool on early backend response
                if (!backendKeepAlive || !requestFullySent) {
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
        if (!requestFullySent && ctx.channel().isWritable() && inboundChannel.isActive()) {
            inboundChannel.config().setAutoRead(true);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (!completed) {
            Channel inboundChannel = proxyContext.getInboundChannel();
            if (inboundChannel.isActive()) {
                if (!responseStarted) {
                    recordRejectMetric(HttpResponseStatus.BAD_GATEWAY);
                    ErrorResponses.send(inboundChannel, HttpResponseStatus.BAD_GATEWAY, "Backend Elasticsearch connection closed unexpectedly", false);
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
                    recordRejectMetric(HttpResponseStatus.BAD_GATEWAY);
                    ErrorResponses.send(inboundChannel, HttpResponseStatus.BAD_GATEWAY, "Backend error: " + cause.getMessage(), false);
                } else {
                    inboundChannel.close();
                }
            }
            finishOnce(ctx);
        }
    }

    private void onReadTimeout(ChannelHandlerContext ctx) {
        if (completed) {
            return;
        }
        log.warn("Backend read timeout ({}ms) for reqId={} backend={} uri={}", readTimeoutMs, proxyContext.getRequestId(), proxyContext.getTargetNode().address(), proxyContext.getRequest().uri());
        ctx.channel().close();
        Channel inboundChannel = proxyContext.getInboundChannel();
        if (inboundChannel.isActive()) {
            if (!responseStarted) {
                recordRejectMetric(HttpResponseStatus.GATEWAY_TIMEOUT);
                ErrorResponses.send(inboundChannel, HttpResponseStatus.GATEWAY_TIMEOUT, "Backend Elasticsearch timed out after " + readTimeoutMs + "ms", false);
            } else {
                inboundChannel.close();
            }
        }
        finishOnce(ctx);
    }

    private void recordObservability() {
        double elapsedMs = proxyContext.elapsedMillis();
        String cluster = proxyContext.getTarget() != null ? proxyContext.getTarget().clusterName() : "-";
        String action = proxyContext.getDescriptor().action().name();

        if (metrics != null) {
            metrics.recordRequest(cluster, action, responseStatusCode, elapsedMs);
        }
        if (slowQueryAuditor != null && slowQueryAuditor.isSlow(elapsedMs)) {
            String user = proxyContext.getPrincipal() != null ? proxyContext.getPrincipal().username() : "-";
            slowQueryAuditor.record(new SlowQueryAuditor.SlowQueryEvent(
                    proxyContext.getRequestId(), user, cluster, proxyContext.getTargetNode().address(),
                    proxyContext.getRequest().method().name(), proxyContext.getRequest().uri(), action, responseStatusCode, elapsedMs));
            if (metrics != null) {
                metrics.recordSlowQuery(cluster);
            }
        }
        if (log.isDebugEnabled()) {
            String user = proxyContext.getPrincipal() != null ? proxyContext.getPrincipal().username() : "-";
            String costMs = String.format("%.2f", elapsedMs);
            log.debug("reqId={} user={} cluster={} backend={} method={} uri={} action={} status={} costMs={}", proxyContext.getRequestId(), user, cluster, proxyContext.getTargetNode().address(), proxyContext.getRequest().method(), proxyContext.getRequest().uri(), action, responseStatusCode, costMs);
        }
    }

    private void recordRejectMetric(HttpResponseStatus status) {
        if (metrics != null) {
            metrics.recordRejected(status.code());
        }
    }

    private void finishOnce(ChannelHandlerContext ctx) {
        if (completed) {
            return;
        }
        completed = true;
        if (readTimeoutFuture != null) {
            readTimeoutFuture.cancel(false);
            readTimeoutFuture = null;
        }
        ctx.channel().config().setAutoRead(true);
        if (ctx.pipeline().get(HANDLER_NAME) != null) {
            ctx.pipeline().remove(HANDLER_NAME);
        }
        onCompleted.run();
    }
}

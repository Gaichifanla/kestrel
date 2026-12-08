package io.github.kestrel.core.proxy;

import io.github.kestrel.core.client.BackendConnectionPool;
import io.github.kestrel.core.cluster.ClusterRegistry;
import io.github.kestrel.core.cluster.ClusterTarget;
import io.github.kestrel.core.context.BackendNode;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.DefaultFilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.observability.ProxyMetrics;
import io.github.kestrel.observability.SlowQueryAuditor;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.DefaultHttpRequest;
import io.netty.handler.codec.http.DefaultLastHttpContent;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;

/**
 * Handles client HTTP requests, runs the SPI filter chain, acquires a same-EventLoop
 * backend connection from the pool, and streams request chunks with backpressure.
 */
public class ProxyFrontendHandler extends SimpleChannelInboundHandler<HttpObject> {

    private static final Logger log = LoggerFactory.getLogger(ProxyFrontendHandler.class);

    private final List<ProxyFilter> filters;
    private final ClusterRegistry clusterRegistry;
    private final BackendConnectionPool connectionPool;
    private final ProxyMetrics metrics;
    private final SlowQueryAuditor slowQueryAuditor;
    private final boolean authEnabled;
    private final boolean metricsEnabled;

    private final Queue<HttpContent> pendingContents = new ArrayDeque<>(4);

    private Channel outboundChannel;
    private BackendNode activeNode;
    private boolean acquiringBackend = false;
    private boolean drainingRejectedRequest = false;
    private boolean inspectingBody = false;
    private ProxyContext inspectingContext;
    private CompositeByteBuf inspectionBuffer;

    public ProxyFrontendHandler(List<ProxyFilter> filters, ClusterRegistry clusterRegistry, BackendConnectionPool connectionPool, ProxyMetrics metrics, SlowQueryAuditor slowQueryAuditor, boolean authEnabled, boolean metricsEnabled) {
        this.filters = filters;
        this.clusterRegistry = clusterRegistry;
        this.connectionPool = connectionPool;
        this.metrics = metrics;
        this.slowQueryAuditor = slowQueryAuditor;
        this.authEnabled = authEnabled;
        this.metricsEnabled = metricsEnabled;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) throws Exception {
        if (metrics != null) {
            metrics.onConnectionOpen();
        }
        super.channelActive(ctx);
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, HttpObject msg) {
        if (msg instanceof HttpRequest request) {
            handleHttpRequest(ctx, request);
        }

        if (msg instanceof HttpContent content) {
            handleHttpContent(ctx, content);
        }
    }

    private void handleHttpRequest(ChannelHandlerContext ctx, HttpRequest request) {
        drainingRejectedRequest = false;
        releasePendingContents();
        releaseInspectionBuffer();

        if (handleInternalEndpoint(ctx, request)) {
            drainingRejectedRequest = true;
            return;
        }

        ProxyContext proxyCtx = new ProxyContext(ctx.channel(), request);

        DefaultFilterChain chain = new DefaultFilterChain(filters, c -> {
            if (c.isBodyInspectionRequired()) {
                this.inspectingBody = true;
                this.inspectingContext = c;
                this.inspectionBuffer = ctx.alloc().compositeBuffer();
            } else {
                dispatchToBackend(c);
            }
        });
        chain.next(proxyCtx);

        if (proxyCtx.isShortCircuited()) {
            drainingRejectedRequest = true;
            HttpResponseStatus status = proxyCtx.getRejectStatus() != null ? proxyCtx.getRejectStatus() : HttpResponseStatus.FORBIDDEN;
            String message = proxyCtx.getRejectMessage() != null ? proxyCtx.getRejectMessage() : "Request rejected by proxy filter";
            sendError(ctx.channel(), status, message, HttpUtil.isKeepAlive(request));
        }
    }

    private void dispatchToBackend(ProxyContext proxyCtx) {
        Channel inboundChannel = proxyCtx.getInboundChannel();
        ClusterTarget target = proxyCtx.getTarget();
        if (target == null) {
            target = clusterRegistry.selectDefaultTarget();
            proxyCtx.setTarget(target);
        }
        BackendNode targetNode = target.node();

        HttpRequest inboundReq = proxyCtx.getRequest();
        boolean clientKeepAlive = HttpUtil.isKeepAlive(inboundReq);

        // Build clean outbound HttpRequest header (preserving raw headers, updating Host & backend credentials)
        DefaultHttpRequest outboundReq = new DefaultHttpRequest(inboundReq.protocolVersion(), inboundReq.method(), inboundReq.uri());
        outboundReq.headers().set(inboundReq.headers());
        outboundReq.headers().set(HttpHeaderNames.HOST, targetNode.address());
        if (target.hasBackendAuth()) {
            outboundReq.headers().set(HttpHeaderNames.AUTHORIZATION, target.basicAuthHeader());
        } else if (authEnabled) {
            outboundReq.headers().remove(HttpHeaderNames.AUTHORIZATION);
        }
        HttpUtil.setKeepAlive(outboundReq, true);

        // Pause reading further body chunks until the backend channel is ready
        inboundChannel.config().setAutoRead(false);
        acquiringBackend = true;
        activeNode = targetNode;

        BackendNode finalNode = targetNode;
        connectionPool.acquire(inboundChannel.eventLoop(), finalNode).addListener(future -> {
            acquiringBackend = false;
            if (!future.isSuccess()) {
                log.error("Failed to acquire backend connection to {} for reqId={}", finalNode.address(), proxyCtx.getRequestId(), future.cause());
                releasePendingContents();
                if (inboundChannel.isActive()) {
                    inboundChannel.config().setAutoRead(true);
                    sendError(inboundChannel, HttpResponseStatus.BAD_GATEWAY, "Failed to connect to Elasticsearch node: " + finalNode.address(), false);
                }
                return;
            }

            Channel backendCh = (Channel) future.getNow();
            if (!inboundChannel.isActive()) {
                releasePendingContents();
                connectionPool.release(inboundChannel.eventLoop(), finalNode, backendCh);
                return;
            }

            this.outboundChannel = backendCh;
            Runnable onCompleted = () -> onBackendCompleted(inboundChannel, finalNode, backendCh);
            backendCh.pipeline().addLast(ProxyBackendHandler.HANDLER_NAME, new ProxyBackendHandler(proxyCtx, clientKeepAlive, metrics, slowQueryAuditor, onCompleted));

            backendCh.write(outboundReq);

            // Flush any HttpContent chunks that arrived in the same decode batch as HttpRequest
            boolean sawLast = false;
            HttpContent pending;
            while ((pending = pendingContents.poll()) != null) {
                if (pending instanceof LastHttpContent) {
                    sawLast = true;
                }
                backendCh.write(pending);
            }
            if (sawLast) {
                backendCh.flush();
            } else {
                backendCh.flush();
                if (backendCh.isWritable()) {
                    inboundChannel.config().setAutoRead(true);
                }
            }
        });
    }

    private void handleHttpContent(ChannelHandlerContext ctx, HttpContent content) {
        if (drainingRejectedRequest) {
            if (content instanceof LastHttpContent) {
                drainingRejectedRequest = false;
            }
            return;
        }

        if (inspectingBody) {
            handleInspectedContent(ctx, content);
            return;
        }

        if (acquiringBackend) {
            pendingContents.add((HttpContent) ReferenceCountUtil.retain(content));
            return;
        }

        if (outboundChannel != null && outboundChannel.isActive()) {
            boolean isLast = content instanceof LastHttpContent;
            if (isLast) {
                outboundChannel.writeAndFlush(ReferenceCountUtil.retain(content));
            } else {
                outboundChannel.write(ReferenceCountUtil.retain(content));
                if (!outboundChannel.isWritable()) {
                    ctx.channel().config().setAutoRead(false);
                }
            }
        }
    }

    private void handleInspectedContent(ChannelHandlerContext ctx, HttpContent content) {
        ByteBuf chunk = content.content();
        int maxBytes = inspectingContext.getMaxInspectBodyBytes();
        if (chunk.isReadable()) {
            if (inspectionBuffer.readableBytes() + chunk.readableBytes() > maxBytes) {
                ProxyContext rejectedCtx = inspectingContext;
                releaseInspectionBuffer();
                if (!(content instanceof LastHttpContent)) {
                    drainingRejectedRequest = true;
                }
                sendError(ctx.channel(), HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE, "Request body exceeds inspection limit (" + maxBytes + " bytes)", HttpUtil.isKeepAlive(rejectedCtx.getRequest()));
                return;
            }
            inspectionBuffer.addComponent(true, chunk.retain());
        }

        if (content instanceof LastHttpContent) {
            ProxyContext readyCtx = inspectingContext;
            CompositeByteBuf fullBody = inspectionBuffer;
            this.inspectingBody = false;
            this.inspectingContext = null;
            this.inspectionBuffer = null;

            readyCtx.runBodyInspectors(fullBody);
            if (readyCtx.isShortCircuited()) {
                ReferenceCountUtil.safeRelease(fullBody);
                HttpResponseStatus status = readyCtx.getRejectStatus() != null ? readyCtx.getRejectStatus() : HttpResponseStatus.FORBIDDEN;
                String message = readyCtx.getRejectMessage() != null ? readyCtx.getRejectMessage() : "Request rejected by body inspector";
                sendError(ctx.channel(), status, message, HttpUtil.isKeepAlive(readyCtx.getRequest()));
                return;
            }

            pendingContents.add(new DefaultLastHttpContent(fullBody));
            dispatchToBackend(readyCtx);
        }
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
        if (outboundChannel != null && outboundChannel.isActive()) {
            outboundChannel.flush();
        }
    }

    @Override
    public void channelWritabilityChanged(ChannelHandlerContext ctx) {
        if (ctx.channel().isWritable() && outboundChannel != null && outboundChannel.isActive()) {
            outboundChannel.config().setAutoRead(true);
        }
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (metrics != null) {
            metrics.onConnectionClose();
        }
        releasePendingContents();
        releaseInspectionBuffer();
        if (outboundChannel != null) {
            Channel ch = outboundChannel;
            BackendNode node = activeNode;
            outboundChannel = null;
            activeNode = null;
            ch.close();
            if (node != null) {
                connectionPool.release(ctx.channel().eventLoop(), node, ch);
            }
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Frontend error on channel={}", ctx.channel().remoteAddress(), cause);
        releasePendingContents();
        releaseInspectionBuffer();
        ctx.close();
    }

    private void onBackendCompleted(Channel inboundChannel, BackendNode node, Channel backendCh) {
        if (this.outboundChannel == backendCh) {
            this.outboundChannel = null;
            this.activeNode = null;
        }
        connectionPool.release(inboundChannel.eventLoop(), node, backendCh);
        if (inboundChannel.isActive()) {
            inboundChannel.config().setAutoRead(true);
        }
    }

    private void releasePendingContents() {
        HttpContent content;
        while ((content = pendingContents.poll()) != null) {
            ReferenceCountUtil.safeRelease(content);
        }
    }

    private void releaseInspectionBuffer() {
        this.inspectingBody = false;
        this.inspectingContext = null;
        if (this.inspectionBuffer != null) {
            ReferenceCountUtil.safeRelease(this.inspectionBuffer);
            this.inspectionBuffer = null;
        }
    }

    private boolean handleInternalEndpoint(ChannelHandlerContext ctx, HttpRequest request) {
        String uri = request.uri();
        if ("/_kestrel/health".equals(uri)) {
            sendTextResponse(ctx.channel(), HttpResponseStatus.OK, "application/json; charset=UTF-8", clusterRegistry.toHealthJson(), HttpUtil.isKeepAlive(request));
            return true;
        }
        if (metricsEnabled && metrics != null && "/_kestrel/metrics".equals(uri)) {
            sendTextResponse(ctx.channel(), HttpResponseStatus.OK, "text/plain; version=0.0.4; charset=UTF-8", metrics.toPrometheusText(), HttpUtil.isKeepAlive(request));
            return true;
        }
        return false;
    }

    private void sendTextResponse(Channel channel, HttpResponseStatus status, String contentType, String body, boolean keepAlive) {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.wrappedBuffer(bytes));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, contentType);
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        HttpUtil.setKeepAlive(response, keepAlive);

        var future = channel.writeAndFlush(response);
        if (!keepAlive) {
            future.addListener(ChannelFutureListener.CLOSE);
        }
    }

    private void sendError(Channel channel, HttpResponseStatus status, String message, boolean keepAlive) {
        if (metrics != null) {
            metrics.recordRejected(status.code());
        }
        String body = "{\"error\":\"" + status.reasonPhrase() + "\",\"reason\":\"" + message.replace("\"", "'") + "\"}";
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.wrappedBuffer(bytes));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=UTF-8");
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        if (HttpResponseStatus.UNAUTHORIZED.equals(status)) {
            response.headers().set(HttpHeaderNames.WWW_AUTHENTICATE, "Basic realm=\"kestrel\"");
        }
        HttpUtil.setKeepAlive(response, keepAlive);

        var future = channel.writeAndFlush(response);
        if (!keepAlive) {
            future.addListener(ChannelFutureListener.CLOSE);
        }
    }
}

package io.github.kestrel.core.proxy;

import io.github.kestrel.core.auth.AccountPrincipal;
import io.github.kestrel.core.client.BackendConnectionPool;
import io.github.kestrel.core.cluster.ClusterRegistry;
import io.github.kestrel.core.cluster.ClusterTarget;
import io.github.kestrel.core.context.BackendNode;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.DefaultFilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.filter.builtin.BasicAuthFilter;
import io.github.kestrel.observability.ProxyMetrics;
import io.github.kestrel.observability.SlowQueryAuditor;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.CompositeByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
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
import io.netty.handler.timeout.IdleStateEvent;
import io.netty.util.ReferenceCountUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Queue;

/**
 * Explicit finite-state-machine frontend handler.
 * Enforces HTTP/1.1 request/response serialization (anti-pipelining corruption),
 * RFC 7230 hop-by-hop header stripping, global body buffering caps, and single-owner backend pool release.
 */
public class ProxyFrontendHandler extends SimpleChannelInboundHandler<HttpObject> {

    private static final Logger log = LoggerFactory.getLogger(ProxyFrontendHandler.class);

    private enum State {
        IDLE,
        BUFFERING_BODY,
        ACQUIRING_BACKEND,
        STREAMING_REQUEST,
        AWAITING_RESPONSE,
        DRAINING
    }

    private final List<ProxyFilter> filters;
    private final BasicAuthFilter authFilter;
    private final ClusterRegistry clusterRegistry;
    private final BackendConnectionPool connectionPool;
    private final GlobalBufferLimiter bufferLimiter;
    private final ProxyMetrics metrics;
    private final SlowQueryAuditor slowQueryAuditor;
    private final boolean authEnabled;
    private final boolean metricsEnabled;
    private final int readTimeoutMs;

    private final Queue<HttpContent> pendingContents = new ArrayDeque<>(4);

    private State state = State.IDLE;
    private Channel outboundChannel;
    private ProxyBackendHandler backendHandler;
    private ProxyContext inspectingContext;
    private CompositeByteBuf inspectionBuffer;
    private long reservedBufferBytes = 0;

    public ProxyFrontendHandler(List<ProxyFilter> filters, BasicAuthFilter authFilter, ClusterRegistry clusterRegistry,
                                BackendConnectionPool connectionPool, GlobalBufferLimiter bufferLimiter,
                                ProxyMetrics metrics, SlowQueryAuditor slowQueryAuditor,
                                boolean authEnabled, boolean metricsEnabled, int readTimeoutMs) {
        this.filters = filters;
        this.authFilter = authFilter;
        this.clusterRegistry = clusterRegistry;
        this.connectionPool = connectionPool;
        this.bufferLimiter = bufferLimiter;
        this.metrics = metrics;
        this.slowQueryAuditor = slowQueryAuditor;
        this.authEnabled = authEnabled;
        this.metricsEnabled = metricsEnabled;
        this.readTimeoutMs = readTimeoutMs;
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
        releasePendingContents();
        releaseInspectionBuffer();

        if (handleInternalEndpoint(ctx, request)) {
            state = State.DRAINING;
            return;
        }

        ProxyContext proxyCtx = new ProxyContext(ctx.channel(), request);

        DefaultFilterChain chain = new DefaultFilterChain(filters, c -> {
            if (c.isBodyInspectionRequired()) {
                this.state = State.BUFFERING_BODY;
                this.inspectingContext = c;
                this.inspectionBuffer = ctx.alloc().compositeBuffer(Integer.MAX_VALUE);
            } else {
                dispatchToBackend(c);
            }
        });
        chain.next(proxyCtx);

        if (proxyCtx.isShortCircuited()) {
            state = State.DRAINING;
            HttpResponseStatus status = proxyCtx.getRejectStatus() != null ? proxyCtx.getRejectStatus() : HttpResponseStatus.FORBIDDEN;
            String message = proxyCtx.getRejectMessage() != null ? proxyCtx.getRejectMessage() : "Request rejected by proxy filter";
            rejectWithMetric(ctx.channel(), status, message, HttpUtil.isKeepAlive(request));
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

        DefaultHttpRequest outboundReq = new DefaultHttpRequest(inboundReq.protocolVersion(), inboundReq.method(), inboundReq.uri());
        outboundReq.headers().set(inboundReq.headers());
        HopByHopHeaders.strip(outboundReq.headers());
        outboundReq.headers().set(HttpHeaderNames.HOST, targetNode.hostHeader());
        if (target.hasBackendAuth()) {
            outboundReq.headers().set(HttpHeaderNames.AUTHORIZATION, target.basicAuthHeader());
        } else if (authEnabled) {
            outboundReq.headers().remove(HttpHeaderNames.AUTHORIZATION);
        }
        HttpUtil.setKeepAlive(outboundReq, true);

        // Pause reading further body chunks until the backend channel is acquired
        inboundChannel.config().setAutoRead(false);
        state = State.ACQUIRING_BACKEND;

        BackendNode finalNode = targetNode;
        boolean tlsEnabled = target.isTlsEnabled();
        connectionPool.acquire(inboundChannel.eventLoop(), finalNode, target.sslContext()).addListener(future -> {
            if (!future.isSuccess()) {
                log.error("Failed to acquire backend connection to {} for reqId={}", finalNode.address(), proxyCtx.getRequestId(), future.cause());
                releasePendingContents();
                state = State.IDLE;
                if (inboundChannel.isActive()) {
                    inboundChannel.config().setAutoRead(true);
                    rejectWithMetric(inboundChannel, HttpResponseStatus.BAD_GATEWAY, "Failed to connect to Elasticsearch node: " + finalNode.address(), false);
                }
                return;
            }

            Channel backendCh = (Channel) future.getNow();
            if (!inboundChannel.isActive()) {
                releasePendingContents();
                state = State.IDLE;
                connectionPool.release(inboundChannel.eventLoop(), finalNode, tlsEnabled, backendCh);
                return;
            }

            Runnable onCompleted = () -> onBackendCompleted(inboundChannel, finalNode, tlsEnabled, backendCh);
            ProxyBackendHandler handler = new ProxyBackendHandler(proxyCtx, clientKeepAlive, readTimeoutMs, metrics, slowQueryAuditor, onCompleted);
            this.outboundChannel = backendCh;
            this.backendHandler = handler;
            backendCh.pipeline().addLast(ProxyBackendHandler.HANDLER_NAME, handler);

            backendCh.write(outboundReq);

            boolean sawLast = false;
            HttpContent pending;
            while ((pending = pendingContents.poll()) != null) {
                if (pending instanceof LastHttpContent) {
                    sawLast = true;
                }
                backendCh.write(pending);
            }
            backendCh.flush();

            if (sawLast) {
                state = State.AWAITING_RESPONSE;
                handler.markRequestFullySent();
                // Keep inbound autoRead=false until response completes (prevents pipelining state corruption)
                inboundChannel.config().setAutoRead(false);
            } else {
                state = State.STREAMING_REQUEST;
                if (backendCh.isWritable()) {
                    inboundChannel.config().setAutoRead(true);
                }
            }
        });
    }

    private void handleHttpContent(ChannelHandlerContext ctx, HttpContent content) {
        switch (state) {
            case DRAINING -> {
                if (content instanceof LastHttpContent) {
                    state = State.IDLE;
                }
            }
            case BUFFERING_BODY -> handleInspectedContent(ctx, content);
            case ACQUIRING_BACKEND -> pendingContents.add((HttpContent) ReferenceCountUtil.retain(content));
            case STREAMING_REQUEST -> forwardStreamingContent(ctx, content);
            case IDLE, AWAITING_RESPONSE -> {
                // Unexpected trailing content; ignore safely
            }
        }
    }

    private void forwardStreamingContent(ChannelHandlerContext ctx, HttpContent content) {
        if (outboundChannel == null || !outboundChannel.isActive()) {
            return;
        }
        boolean isLast = content instanceof LastHttpContent;
        if (isLast) {
            state = State.AWAITING_RESPONSE;
            if (backendHandler != null) {
                backendHandler.markRequestFullySent();
            }
            ctx.channel().config().setAutoRead(false);
            outboundChannel.writeAndFlush(ReferenceCountUtil.retain(content));
        } else {
            outboundChannel.write(ReferenceCountUtil.retain(content));
            if (!outboundChannel.isWritable()) {
                ctx.channel().config().setAutoRead(false);
            }
        }
    }

    private void handleInspectedContent(ChannelHandlerContext ctx, HttpContent content) {
        ByteBuf chunk = content.content();
        int chunkLen = chunk.readableBytes();
        int maxBytes = inspectingContext.getMaxInspectBodyBytes();

        if (chunkLen > 0) {
            if (inspectionBuffer.readableBytes() + chunkLen > maxBytes) {
                ProxyContext rejectedCtx = inspectingContext;
                releaseInspectionBuffer();
                state = (content instanceof LastHttpContent) ? State.IDLE : State.DRAINING;
                rejectWithMetric(ctx.channel(), HttpResponseStatus.REQUEST_ENTITY_TOO_LARGE, "Request body exceeds inspection limit (" + maxBytes + " bytes)", HttpUtil.isKeepAlive(rejectedCtx.getRequest()));
                return;
            }
            if (!bufferLimiter.tryAcquire(chunkLen)) {
                ProxyContext rejectedCtx = inspectingContext;
                releaseInspectionBuffer();
                state = (content instanceof LastHttpContent) ? State.IDLE : State.DRAINING;
                rejectWithMetric(ctx.channel(), HttpResponseStatus.TOO_MANY_REQUESTS, "Proxy global body buffer capacity exceeded; retry later", HttpUtil.isKeepAlive(rejectedCtx.getRequest()));
                return;
            }
            reservedBufferBytes += chunkLen;
            inspectionBuffer.addComponent(true, chunk.retain());
        }

        if (content instanceof LastHttpContent) {
            ProxyContext readyCtx = inspectingContext;
            CompositeByteBuf fullBody = inspectionBuffer;
            long reserved = reservedBufferBytes;
            this.inspectingContext = null;
            this.inspectionBuffer = null;
            this.reservedBufferBytes = 0;

            try {
                readyCtx.runBodyInspectors(fullBody);
            } finally {
                bufferLimiter.release(reserved);
            }

            if (readyCtx.isShortCircuited()) {
                ReferenceCountUtil.safeRelease(fullBody);
                state = State.IDLE;
                HttpResponseStatus status = readyCtx.getRejectStatus() != null ? readyCtx.getRejectStatus() : HttpResponseStatus.FORBIDDEN;
                String message = readyCtx.getRejectMessage() != null ? readyCtx.getRejectMessage() : "Request rejected by body inspector";
                rejectWithMetric(ctx.channel(), status, message, HttpUtil.isKeepAlive(readyCtx.getRequest()));
                return;
            }

            pendingContents.add(new DefaultLastHttpContent(fullBody));
            dispatchToBackend(readyCtx);
        }
    }

    @Override
    public void channelReadComplete(ChannelHandlerContext ctx) {
        if (state == State.STREAMING_REQUEST && outboundChannel != null && outboundChannel.isActive()) {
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
    public void userEventTriggered(ChannelHandlerContext ctx, Object evt) throws Exception {
        if (evt instanceof IdleStateEvent && state == State.IDLE) {
            log.debug("Closing idle client connection: {}", ctx.channel().remoteAddress());
            ctx.close();
            return;
        }
        super.userEventTriggered(ctx, evt);
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        if (metrics != null) {
            metrics.onConnectionClose();
        }
        releasePendingContents();
        releaseInspectionBuffer();
        state = State.IDLE;
        // Backend handler is the sole owner of pool release; we only close the channel here
        if (outboundChannel != null) {
            Channel ch = outboundChannel;
            outboundChannel = null;
            backendHandler = null;
            ch.close();
        }
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        log.error("Frontend error on channel={}", ctx.channel().remoteAddress(), cause);
        releasePendingContents();
        releaseInspectionBuffer();
        ctx.close();
    }

    private void onBackendCompleted(Channel inboundChannel, BackendNode node, boolean tlsEnabled, Channel backendCh) {
        if (this.outboundChannel == backendCh) {
            this.outboundChannel = null;
            this.backendHandler = null;
            this.state = State.IDLE;
        }
        connectionPool.release(inboundChannel.eventLoop(), node, tlsEnabled, backendCh);
        if (inboundChannel.isActive()) {
            inboundChannel.config().setAutoRead(true);
        }
    }

    private boolean handleInternalEndpoint(ChannelHandlerContext ctx, HttpRequest request) {
        String path = stripQueryString(request.uri());
        boolean isHealth = "/_kestrel/health".equals(path);
        boolean isMetrics = metricsEnabled && metrics != null && "/_kestrel/metrics".equals(path);
        if (!isHealth && !isMetrics) {
            return false;
        }

        boolean keepAlive = HttpUtil.isKeepAlive(request);
        if (authEnabled && authFilter != null) {
            String authHeader = request.headers().get(HttpHeaderNames.AUTHORIZATION);
            AccountPrincipal principal = authFilter.authenticateHeader(authHeader);
            if (principal == null) {
                rejectWithMetric(ctx.channel(), HttpResponseStatus.UNAUTHORIZED, "Authentication required for internal endpoint", keepAlive);
                return true;
            }
            if (!principal.allowMonitor() && !principal.allowAdmin()) {
                rejectWithMetric(ctx.channel(), HttpResponseStatus.FORBIDDEN, "Account '" + principal.username() + "' has no monitor permission", keepAlive);
                return true;
            }
        }

        if (isHealth) {
            HttpResponseStatus status = clusterRegistry.isAnyNodeHealthy() ? HttpResponseStatus.OK : HttpResponseStatus.SERVICE_UNAVAILABLE;
            sendTextResponse(ctx.channel(), status, "application/json; charset=UTF-8", clusterRegistry.toHealthJson(), keepAlive);
        } else {
            sendTextResponse(ctx.channel(), HttpResponseStatus.OK, "text/plain; version=0.0.4; charset=UTF-8", metrics.toPrometheusText(), keepAlive);
        }
        return true;
    }

    private void rejectWithMetric(Channel channel, HttpResponseStatus status, String message, boolean keepAlive) {
        if (metrics != null) {
            metrics.recordRejected(status.code());
        }
        ErrorResponses.send(channel, status, message, keepAlive);
    }

    private void sendTextResponse(Channel channel, HttpResponseStatus status, String contentType, String body, boolean keepAlive) {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.wrappedBuffer(bytes));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, contentType);
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        HttpUtil.setKeepAlive(response, keepAlive);

        ChannelFuture future = channel.writeAndFlush(response);
        if (!keepAlive) {
            future.addListener(ChannelFutureListener.CLOSE);
        }
    }

    private void releasePendingContents() {
        HttpContent content;
        while ((content = pendingContents.poll()) != null) {
            ReferenceCountUtil.safeRelease(content);
        }
    }

    private void releaseInspectionBuffer() {
        this.inspectingContext = null;
        if (this.inspectionBuffer != null) {
            ReferenceCountUtil.safeRelease(this.inspectionBuffer);
            this.inspectionBuffer = null;
        }
        if (this.reservedBufferBytes > 0) {
            bufferLimiter.release(this.reservedBufferBytes);
            this.reservedBufferBytes = 0;
        }
    }

    private static String stripQueryString(String uri) {
        if (uri == null) {
            return "";
        }
        int q = uri.indexOf('?');
        return q >= 0 ? uri.substring(0, q) : uri;
    }
}

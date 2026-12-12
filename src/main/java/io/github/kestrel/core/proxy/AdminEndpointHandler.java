package io.github.kestrel.core.proxy;

import io.github.kestrel.core.auth.AccountPrincipal;
import io.github.kestrel.core.cluster.ClusterRegistry;
import io.github.kestrel.filter.builtin.BasicAuthFilter;
import io.github.kestrel.observability.ProxyMetrics;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpContent;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpObject;
import io.netty.handler.codec.http.HttpRequest;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;
import io.netty.handler.codec.http.LastHttpContent;
import io.netty.util.ReferenceCountUtil;

import java.nio.charset.StandardCharsets;

/**
 * Handles Kestrel internal management endpoints (/_kestrel/health and /_kestrel/metrics)
 * before requests reach ProxyFrontendHandler. Non-internal requests pass through untouched.
 */
public class AdminEndpointHandler extends SimpleChannelInboundHandler<HttpObject> {

    private final BasicAuthFilter authFilter;
    private final ClusterRegistry clusterRegistry;
    private final ProxyMetrics metrics;
    private final boolean authEnabled;
    private final boolean metricsEnabled;

    private boolean drainingInternalRequest = false;

    public AdminEndpointHandler(BasicAuthFilter authFilter, ClusterRegistry clusterRegistry, ProxyMetrics metrics, boolean authEnabled, boolean metricsEnabled) {
        this.authFilter = authFilter;
        this.clusterRegistry = clusterRegistry;
        this.metrics = metrics;
        this.authEnabled = authEnabled;
        this.metricsEnabled = metricsEnabled;
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, HttpObject msg) {
        if (msg instanceof HttpRequest request) {
            drainingInternalRequest = false;
            if (tryHandleInternal(ctx, request)) {
                drainingInternalRequest = true;
                return;
            }
        }

        if (msg instanceof HttpContent content) {
            if (drainingInternalRequest) {
                if (content instanceof LastHttpContent) {
                    drainingInternalRequest = false;
                }
                return;
            }
        }

        ctx.fireChannelRead(ReferenceCountUtil.retain(msg));
    }

    private boolean tryHandleInternal(ChannelHandlerContext ctx, HttpRequest request) {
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
                if (metrics != null) {
                    metrics.recordRejected(HttpResponseStatus.UNAUTHORIZED.code());
                }
                ErrorResponses.send(ctx.channel(), HttpResponseStatus.UNAUTHORIZED, "Authentication required for internal endpoint", keepAlive);
                return true;
            }
            if (!principal.allowMonitor() && !principal.allowAdmin()) {
                if (metrics != null) {
                    metrics.recordRejected(HttpResponseStatus.FORBIDDEN.code());
                }
                ErrorResponses.send(ctx.channel(), HttpResponseStatus.FORBIDDEN, "Account '" + principal.username() + "' has no monitor permission", keepAlive);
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

    private static String stripQueryString(String uri) {
        if (uri == null) {
            return "";
        }
        int q = uri.indexOf('?');
        return q >= 0 ? uri.substring(0, q) : uri;
    }
}

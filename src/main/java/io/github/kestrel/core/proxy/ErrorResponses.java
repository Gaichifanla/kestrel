package io.github.kestrel.core.proxy;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelFutureListener;
import io.netty.handler.codec.http.DefaultFullHttpResponse;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.HttpUtil;
import io.netty.handler.codec.http.HttpVersion;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Renders Elasticsearch-compatible JSON error responses so official ES SDKs parse exceptions cleanly.
 */
public final class ErrorResponses {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private ErrorResponses() {
    }

    public static void send(Channel channel, HttpResponseStatus status, String reason, boolean keepAlive) {
        if (channel == null || !channel.isActive()) {
            return;
        }
        byte[] bytes = buildJson(status, reason);
        DefaultFullHttpResponse response = new DefaultFullHttpResponse(HttpVersion.HTTP_1_1, status, Unpooled.wrappedBuffer(bytes));
        response.headers().set(HttpHeaderNames.CONTENT_TYPE, "application/json; charset=UTF-8");
        response.headers().setInt(HttpHeaderNames.CONTENT_LENGTH, bytes.length);
        if (HttpResponseStatus.UNAUTHORIZED.equals(status)) {
            response.headers().set(HttpHeaderNames.WWW_AUTHENTICATE, "Basic realm=\"kestrel\"");
        } else if (HttpResponseStatus.TOO_MANY_REQUESTS.equals(status)) {
            response.headers().set(HttpHeaderNames.RETRY_AFTER, "1");
        }
        HttpUtil.setKeepAlive(response, keepAlive);

        ChannelFuture future = channel.writeAndFlush(response);
        if (!keepAlive) {
            future.addListener(ChannelFutureListener.CLOSE);
        }
    }

    public static byte[] buildJson(HttpResponseStatus status, String reason) {
        String errorType = mapErrorType(status);
        String safeReason = reason != null ? reason : status.reasonPhrase();
        Map<String, Object> errorObj = new LinkedHashMap<>(2);
        errorObj.put("type", errorType);
        errorObj.put("reason", safeReason);

        Map<String, Object> root = new LinkedHashMap<>(2);
        root.put("error", errorObj);
        root.put("status", status.code());
        try {
            return MAPPER.writeValueAsBytes(root);
        } catch (JsonProcessingException e) {
            String fallback = "{\"error\":{\"type\":\"" + errorType + "\",\"reason\":\"internal error\"},\"status\":" + status.code() + "}";
            return fallback.getBytes(StandardCharsets.UTF_8);
        }
    }

    private static String mapErrorType(HttpResponseStatus status) {
        int code = status.code();
        return switch (code) {
            case 401 -> "security_exception";
            case 403 -> "security_exception";
            case 413 -> "request_entity_too_large_exception";
            case 429 -> "es_rejected_execution_exception";
            case 502 -> "bad_gateway_exception";
            case 503 -> "service_unavailable_exception";
            case 504 -> "gateway_timeout_exception";
            default -> "kestrel_proxy_exception";
        };
    }
}

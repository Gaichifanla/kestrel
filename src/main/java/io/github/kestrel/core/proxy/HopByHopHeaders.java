package io.github.kestrel.core.proxy;

import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpHeaders;
import io.netty.util.AsciiString;

import java.util.List;

/**
 * Strips RFC 7230 Section 6.1 hop-by-hop HTTP headers before forwarding to backend nodes.
 * Preserves Transfer-Encoding because Kestrel streams request chunks verbatim.
 */
public final class HopByHopHeaders {

    private static final AsciiString KEEP_ALIVE = AsciiString.cached("Keep-Alive");
    private static final AsciiString HTTP2_SETTINGS = AsciiString.cached("HTTP2-Settings");
    private static final AsciiString PROXY_CONNECTION = AsciiString.cached("Proxy-Connection");

    private HopByHopHeaders() {
    }

    public static void strip(HttpHeaders headers) {
        if (headers == null || headers.isEmpty()) {
            return;
        }
        List<String> connectionValues = headers.getAll(HttpHeaderNames.CONNECTION);
        for (String val : connectionValues) {
            int start = 0;
            int len = val.length();
            for (int i = 0; i <= len; i++) {
                if (i == len || val.charAt(i) == ',') {
                    String token = val.substring(start, i).trim();
                    if (!token.isEmpty() && !HttpHeaderNames.TRANSFER_ENCODING.contentEqualsIgnoreCase(token)) {
                        headers.remove(token);
                    }
                    start = i + 1;
                }
            }
        }
        headers.remove(HttpHeaderNames.CONNECTION);
        headers.remove(KEEP_ALIVE);
        headers.remove(HttpHeaderNames.PROXY_AUTHENTICATE);
        headers.remove(HttpHeaderNames.PROXY_AUTHORIZATION);
        headers.remove(PROXY_CONNECTION);
        headers.remove(HttpHeaderNames.TE);
        headers.remove(HttpHeaderNames.TRAILER);
        headers.remove(HttpHeaderNames.UPGRADE);
        headers.remove(HTTP2_SETTINGS);
        headers.remove(HttpHeaderNames.EXPECT);
    }
}

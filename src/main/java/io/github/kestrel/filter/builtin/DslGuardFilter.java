package io.github.kestrel.filter.builtin;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.protocol.RequestDescriptor;
import io.github.kestrel.protocol.RestAction;
import io.github.kestrel.protocol.SearchDslInspector;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.QueryStringDecoder;

import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Protects Elasticsearch clusters from destructive index deletions and risky _search DSL queries
 * (deep pagination, oversized result windows, leading wildcard queries).
 */
public class DslGuardFilter implements ProxyFilter {

    private final ProxyConfig.GuardConfig config;

    public DslGuardFilter(ProxyConfig.GuardConfig config) {
        this.config = config != null ? config : new ProxyConfig.GuardConfig();
    }

    @Override
    public String name() {
        return "dsl-guard";
    }

    @Override
    public int order() {
        return 30;
    }

    @Override
    public void onRequest(ProxyContext ctx, FilterChain chain) {
        if (!config.isEnabled()) {
            chain.next(ctx);
            return;
        }

        RequestDescriptor descriptor = ctx.getDescriptor();

        // 1. Zero-overhead URI guard: block wildcard/all index deletion (e.g. DELETE /*, DELETE /_all, DELETE /logs-*)
        if (config.isBlockWildcardDelete()
                && HttpMethod.DELETE.equals(ctx.getRequest().method())
                && descriptor.action() == RestAction.INDEX_WRITE
                && descriptor.wildcardIndex()) {
            ctx.reject(HttpResponseStatus.FORBIDDEN, "Wildcard index deletion is forbidden: " + descriptor.rawPath());
            return;
        }

        // 2. Search-specific guards: URL query params + on-demand streaming body inspection
        if (descriptor.action() == RestAction.SEARCH) {
            Optional<String> queryViolation = checkQueryParams(ctx.getRequest().uri());
            if (queryViolation.isPresent()) {
                ctx.reject(HttpResponseStatus.FORBIDDEN, queryViolation.get());
                return;
            }

            if ("_search".equals(descriptor.endpoint()) || descriptor.endpoint().endsWith("/_search")) {
                String contentEncoding = ctx.getRequest().headers().get(HttpHeaderNames.CONTENT_ENCODING);
                ctx.enableBodyInspection(config.getMaxSearchBodyBytes(), body -> {
                    Optional<String> bodyViolation = SearchDslInspector.inspect(body, contentEncoding, config);
                    bodyViolation.ifPresent(reason -> {
                        HttpResponseStatus status = reason.startsWith("Unsupported Content-Encoding")
                                ? HttpResponseStatus.UNSUPPORTED_MEDIA_TYPE
                                : HttpResponseStatus.FORBIDDEN;
                        ctx.reject(status, reason);
                    });
                });
            }
        }

        chain.next(ctx);
    }

    private Optional<String> checkQueryParams(String uri) {
        if (uri == null || uri.indexOf('?') < 0) {
            return Optional.empty();
        }
        Map<String, List<String>> params = new QueryStringDecoder(uri).parameters();
        Long from = parseSafeLongParam(params, "from");
        Long size = parseSafeLongParam(params, "size");

        if (size != null && config.getMaxSize() > 0 && size > config.getMaxSize()) {
            return Optional.of("Query param 'size' (" + size + ") exceeds maximum allowed limit (" + config.getMaxSize() + ")");
        }
        long effectiveFrom = from != null ? from : 0L;
        long effectiveSize = size != null ? size : 10L;
        if ((from != null || size != null) && config.getMaxFromPlusSize() > 0) {
            boolean overflow = effectiveFrom > 0 && effectiveSize > Long.MAX_VALUE - effectiveFrom;
            long window = overflow ? Long.MAX_VALUE : effectiveFrom + effectiveSize;
            if (window > config.getMaxFromPlusSize()) {
                return Optional.of("Deep pagination blocked in query params: 'from + size' (" + window + ") exceeds limit (" + config.getMaxFromPlusSize() + ")");
            }
        }
        return Optional.empty();
    }

    private static Long parseSafeLongParam(Map<String, List<String>> params, String key) {
        List<String> values = params.get(key);
        if (values == null || values.isEmpty()) {
            return null;
        }
        String raw = values.get(0).trim();
        if (raw.isEmpty()) {
            return null;
        }
        try {
            return Long.parseLong(raw);
        } catch (NumberFormatException e) {
            // Pure digits overflowing long (e.g. ?size=999999999999999999999) must not bypass the guard
            boolean allDigits = true;
            for (int i = 0; i < raw.length(); i++) {
                if (!Character.isDigit(raw.charAt(i))) {
                    allDigits = false;
                    break;
                }
            }
            return allDigits ? Long.MAX_VALUE / 2 : null;
        }
    }
}

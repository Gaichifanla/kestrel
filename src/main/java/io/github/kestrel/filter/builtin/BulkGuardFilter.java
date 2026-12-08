package io.github.kestrel.filter.builtin;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.auth.AccountPrincipal;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.protocol.BulkMetadataInspector;
import io.github.kestrel.protocol.RequestDescriptor;
import io.github.kestrel.protocol.RestAction;
import io.netty.handler.codec.http.HttpResponseStatus;

import java.util.Optional;

/**
 * Enforces per-item index authorization inside _bulk NDJSON payloads by scanning only metadata lines.
 */
public class BulkGuardFilter implements ProxyFilter {

    private final ProxyConfig.GuardConfig config;

    public BulkGuardFilter(ProxyConfig.GuardConfig config) {
        this.config = config != null ? config : new ProxyConfig.GuardConfig();
    }

    @Override
    public String name() {
        return "bulk-guard";
    }

    @Override
    public int order() {
        return 35;
    }

    @Override
    public void onRequest(ProxyContext ctx, FilterChain chain) {
        if (!config.isEnabled() || !config.isInspectBulkMetadata()) {
            chain.next(ctx);
            return;
        }

        AccountPrincipal principal = ctx.getPrincipal();
        RequestDescriptor descriptor = ctx.getDescriptor();
        if (principal != null && descriptor.action() == RestAction.BULK) {
            String defaultIndex = descriptor.hasIndices() ? descriptor.indices().get(0) : null;
            ctx.enableBodyInspection(config.getMaxBulkInspectBytes(), body -> {
                Optional<String> violation = BulkMetadataInspector.inspect(body, principal, defaultIndex);
                violation.ifPresent(reason -> ctx.reject(HttpResponseStatus.FORBIDDEN, reason));
            });
        }

        chain.next(ctx);
    }
}

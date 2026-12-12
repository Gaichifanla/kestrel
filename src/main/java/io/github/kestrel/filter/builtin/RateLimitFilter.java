package io.github.kestrel.filter.builtin;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.auth.AccountPrincipal;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.core.ratelimit.TokenBucket;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.netty.handler.codec.http.HttpResponseStatus;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Enforces per-account and/or global QPS limits using lock-free TokenBuckets.
 * Rejects excess traffic with HTTP 429 Too Many Requests (with Retry-After header).
 */
public class RateLimitFilter implements ProxyFilter {

    private final boolean enabled;
    private final TokenBucket globalBucket;
    private final Map<String, TokenBucket> accountBuckets;

    public RateLimitFilter(ProxyConfig.RateLimitConfig rateLimitConfig, ProxyConfig.AuthConfig authConfig) {
        boolean rlEnabled = rateLimitConfig != null && rateLimitConfig.isEnabled();
        double burstMult = rateLimitConfig != null ? rateLimitConfig.getBurstMultiplier() : 1.5;
        int defaultQps = rateLimitConfig != null ? rateLimitConfig.getDefaultQps() : 0;

        this.globalBucket = (rlEnabled && defaultQps > 0) ? new TokenBucket(defaultQps, burstMult) : null;

        Map<String, TokenBucket> map = new HashMap<>();
        if (authConfig != null && authConfig.getAccounts() != null) {
            for (Map.Entry<String, ProxyConfig.AccountConfig> entry : authConfig.getAccounts().entrySet()) {
                int qps = entry.getValue().getRateLimitQps();
                if (qps > 0) {
                    map.put(entry.getKey(), new TokenBucket(qps, burstMult));
                }
            }
        }
        this.accountBuckets = Collections.unmodifiableMap(map);
        this.enabled = rlEnabled || !map.isEmpty();
    }

    @Override
    public String name() {
        return "rate-limit";
    }

    @Override
    public int order() {
        return 15;
    }

    @Override
    public void onRequest(ProxyContext ctx, FilterChain chain) {
        if (!enabled) {
            chain.next(ctx);
            return;
        }

        AccountPrincipal principal = ctx.getPrincipal();
        if (principal != null) {
            TokenBucket accountBucket = accountBuckets.get(principal.username());
            if (accountBucket != null && !accountBucket.tryAcquire()) {
                ctx.reject(HttpResponseStatus.TOO_MANY_REQUESTS, "Rate limit exceeded for account '" + principal.username() + "'");
                return;
            }
        }

        if (globalBucket != null && !globalBucket.tryAcquire()) {
            ctx.reject(HttpResponseStatus.TOO_MANY_REQUESTS, "Proxy global rate limit exceeded");
            return;
        }

        chain.next(ctx);
    }
}

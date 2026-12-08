package io.github.kestrel.filter;

import io.github.kestrel.core.context.ProxyContext;

/**
 * SPI extension point for request governance (auth, routing, DSL guard, rate limiting, auditing).
 */
public interface ProxyFilter {

    String name();

    /**
     * Lower order values execute earlier.
     */
    int order();

    void onRequest(ProxyContext ctx, FilterChain chain);
}

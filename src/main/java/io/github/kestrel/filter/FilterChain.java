package io.github.kestrel.filter;

import io.github.kestrel.core.context.ProxyContext;

public interface FilterChain {

    void next(ProxyContext ctx);
}

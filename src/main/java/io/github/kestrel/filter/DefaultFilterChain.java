package io.github.kestrel.filter;

import io.github.kestrel.core.context.ProxyContext;

import java.util.List;
import java.util.function.Consumer;

public class DefaultFilterChain implements FilterChain {

    private final List<ProxyFilter> filters;
    private final Consumer<ProxyContext> terminalAction;
    private int index = 0;

    public DefaultFilterChain(List<ProxyFilter> filters, Consumer<ProxyContext> terminalAction) {
        this.filters = filters;
        this.terminalAction = terminalAction;
    }

    @Override
    public void next(ProxyContext ctx) {
        if (ctx.isShortCircuited()) {
            return;
        }
        if (index < filters.size()) {
            ProxyFilter current = filters.get(index++);
            current.onRequest(ctx, this);
        } else {
            terminalAction.accept(ctx);
        }
    }
}

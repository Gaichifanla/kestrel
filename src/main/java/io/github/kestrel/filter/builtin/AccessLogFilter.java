package io.github.kestrel.filter.builtin;

import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.protocol.RequestDescriptor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AccessLogFilter implements ProxyFilter {

    private static final Logger log = LoggerFactory.getLogger(AccessLogFilter.class);

    @Override
    public String name() {
        return "access-log";
    }

    @Override
    public int order() {
        return 100;
    }

    @Override
    public void onRequest(ProxyContext ctx, FilterChain chain) {
        if (log.isDebugEnabled()) {
            RequestDescriptor info = ctx.getDescriptor();
            log.debug("reqId={} method={} uri={} action={} indices={} remote={}", ctx.getRequestId(), ctx.getRequest().method(), ctx.getRequest().uri(), info.action(), info.indices(), ctx.getInboundChannel().remoteAddress());
        }
        chain.next(ctx);
    }
}

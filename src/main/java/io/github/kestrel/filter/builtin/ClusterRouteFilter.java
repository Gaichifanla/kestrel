package io.github.kestrel.filter.builtin;

import io.github.kestrel.core.cluster.ClusterRegistry;
import io.github.kestrel.core.cluster.ClusterTarget;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.netty.handler.codec.http.HttpResponseStatus;

/**
 * Resolves the target Elasticsearch cluster and node from ClusterRegistry.
 */
public class ClusterRouteFilter implements ProxyFilter {

    private final ClusterRegistry clusterRegistry;

    public ClusterRouteFilter(ClusterRegistry clusterRegistry) {
        this.clusterRegistry = clusterRegistry;
    }

    @Override
    public String name() {
        return "cluster-route";
    }

    @Override
    public int order() {
        return 20;
    }

    @Override
    public void onRequest(ProxyContext ctx, FilterChain chain) {
        if (ctx.getTarget() == null) {
            ClusterTarget target = clusterRegistry.selectTarget(ctx.getTargetCluster());
            if (target == null) {
                ctx.reject(HttpResponseStatus.BAD_GATEWAY, "Target Elasticsearch cluster not found: " + ctx.getTargetCluster());
                return;
            }
            ctx.setTarget(target);
        }
        chain.next(ctx);
    }
}

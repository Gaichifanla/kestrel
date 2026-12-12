package io.github.kestrel.filter.builtin;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.core.context.ProxyContext;
import io.github.kestrel.filter.FilterChain;
import io.github.kestrel.filter.ProxyFilter;
import io.github.kestrel.protocol.RequestDescriptor;
import io.github.kestrel.protocol.RestAction;
import io.github.kestrel.protocol.dsl.DslEvaluationResult;
import io.github.kestrel.protocol.dsl.DslRule;
import io.github.kestrel.protocol.dsl.DslRuleEngine;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.HttpMethod;
import io.netty.handler.codec.http.HttpResponseStatus;
import io.netty.handler.codec.http.QueryStringDecoder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

/**
 * Protects Elasticsearch clusters from destructive wildcard index deletions and risky _search DSL queries
 * using the configurable single-pass DslRuleEngine (default baseline + YAML overrides & custom rules).
 */
public class DslGuardFilter implements ProxyFilter {

    private static final Logger log = LoggerFactory.getLogger(DslGuardFilter.class);

    private final ProxyConfig.GuardConfig config;
    private final DslRuleEngine ruleEngine;

    public DslGuardFilter(ProxyConfig.GuardConfig config) {
        this.config = config != null ? config : new ProxyConfig.GuardConfig();
        this.ruleEngine = new DslRuleEngine(this.config);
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

        // 2. Search-specific guards powered by DslRuleEngine
        if (descriptor.action() == RestAction.SEARCH) {
            String cluster = ctx.getTarget() != null ? ctx.getTarget().clusterName() : ctx.getTargetCluster();
            String account = ctx.getPrincipal() != null ? ctx.getPrincipal().username() : null;
            List<DslRule> activeRules = ruleEngine.selectActiveRules(cluster, descriptor.indices(), account);

            if (!activeRules.isEmpty()) {
                DslEvaluationResult queryResult = checkQueryParams(ctx.getRequest().uri(), activeRules);
                logWarnings(ctx, queryResult.warnings());
                if (queryResult.blocked()) {
                    ctx.reject(queryResult.status(), queryResult.blockedReason());
                    return;
                }

                if ("_search".equals(descriptor.endpoint()) || descriptor.endpoint().endsWith("/_search")) {
                    String contentEncoding = ctx.getRequest().headers().get(HttpHeaderNames.CONTENT_ENCODING);
                    ctx.enableBodyInspection(config.getMaxSearchBodyBytes(), body -> {
                        DslEvaluationResult bodyResult = ruleEngine.evaluateBody(body, contentEncoding, activeRules);
                        logWarnings(ctx, bodyResult.warnings());
                        if (bodyResult.blocked()) {
                            ctx.reject(bodyResult.status(), bodyResult.blockedReason());
                        }
                    });
                }
            }
        }

        chain.next(ctx);
    }

    private DslEvaluationResult checkQueryParams(String uri, List<DslRule> activeRules) {
        if (uri == null || uri.indexOf('?') < 0) {
            return DslEvaluationResult.allowed(List.of());
        }
        Map<String, List<String>> params = new QueryStringDecoder(uri).parameters();
        Long from = parseSafeLongParam(params, "from");
        Long size = parseSafeLongParam(params, "size");
        return ruleEngine.evaluateQueryParams(from, size, activeRules);
    }

    private void logWarnings(ProxyContext ctx, List<String> warnings) {
        if (warnings.isEmpty()) {
            return;
        }
        String user = ctx.getPrincipal() != null ? ctx.getPrincipal().username() : "-";
        for (String warning : warnings) {
            log.warn("DSL_RULE_WARN reqId={} user={} uri={} detail={}", ctx.getRequestId(), user, ctx.getRequest().uri(), warning);
        }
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

package io.github.kestrel.protocol;

import io.github.kestrel.config.ProxyConfig;
import io.github.kestrel.protocol.dsl.DslEvaluationResult;
import io.github.kestrel.protocol.dsl.DslRuleEngine;
import io.netty.buffer.ByteBuf;

import java.util.List;
import java.util.Optional;

/**
 * Convenience facade delegating single-request DSL inspection to {@link DslRuleEngine}.
 */
public final class SearchDslInspector {

    private SearchDslInspector() {
    }

    public static Optional<String> inspect(ByteBuf body, ProxyConfig.GuardConfig cfg) {
        return inspect(body, null, cfg);
    }

    public static Optional<String> inspect(ByteBuf body, String contentEncoding, ProxyConfig.GuardConfig cfg) {
        DslRuleEngine engine = new DslRuleEngine(cfg);
        DslEvaluationResult result = engine.evaluateBody(body, contentEncoding, engine.selectActiveRules(null, List.of(), null));
        return result.blocked() ? Optional.ofNullable(result.blockedReason()) : Optional.empty();
    }
}

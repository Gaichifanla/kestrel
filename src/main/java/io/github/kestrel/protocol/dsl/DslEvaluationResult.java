package io.github.kestrel.protocol.dsl;

import io.netty.handler.codec.http.HttpResponseStatus;

import java.util.List;

/**
 * Outcome of evaluating a search request against active DSL rules.
 */
public record DslEvaluationResult(
        boolean blocked,
        HttpResponseStatus status,
        String blockedRuleId,
        String blockedReason,
        List<String> warnings
) {

    public static DslEvaluationResult allowed(List<String> warnings) {
        return new DslEvaluationResult(false, null, null, null, warnings != null ? List.copyOf(warnings) : List.of());
    }

    public static DslEvaluationResult block(HttpResponseStatus status, String ruleId, String reason, List<String> warnings) {
        return new DslEvaluationResult(true, status, ruleId, reason, warnings != null ? List.copyOf(warnings) : List.of());
    }
}

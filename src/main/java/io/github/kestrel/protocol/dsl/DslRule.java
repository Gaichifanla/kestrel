package io.github.kestrel.protocol.dsl;

import java.util.List;
import java.util.Set;

/**
 * Immutable compiled DSL guard rule with cluster/index/account scoping and account exemptions.
 */
public record DslRule(
        String id,
        DslRuleType type,
        boolean enabled,
        RuleAction action,
        List<String> clusters,
        List<String> indices,
        List<String> accounts,
        Set<String> exemptAccounts,
        long threshold,
        Set<String> forbiddenFields
) {

    public boolean appliesTo(String cluster, List<String> requestIndices, String account) {
        if (!enabled) {
            return false;
        }
        if (account != null && exemptAccounts != null && exemptAccounts.contains(account)) {
            return false;
        }
        if (clusters != null && !clusters.isEmpty()) {
            if (cluster == null || !clusters.contains(cluster)) {
                return false;
            }
        }
        if (accounts != null && !accounts.isEmpty()) {
            if (account == null || !accounts.contains(account)) {
                return false;
            }
        }
        if (indices != null && !indices.isEmpty()) {
            if (requestIndices == null || requestIndices.isEmpty()) {
                return false;
            }
            boolean anyMatched = false;
            for (String reqIdx : requestIndices) {
                if (matchesAnyPattern(reqIdx, indices)) {
                    anyMatched = true;
                    break;
                }
            }
            if (!anyMatched) {
                return false;
            }
        }
        return true;
    }

    private static boolean matchesAnyPattern(String target, List<String> patterns) {
        for (String pattern : patterns) {
            if ("*".equals(pattern)) {
                return true;
            }
            if (pattern.endsWith("*")) {
                String prefix = pattern.substring(0, pattern.length() - 1);
                if (target.startsWith(prefix)) {
                    return true;
                }
            } else if (pattern.equals(target)) {
                return true;
            }
        }
        return false;
    }
}

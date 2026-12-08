package io.github.kestrel.core.auth;

import io.github.kestrel.protocol.RestAction;

import java.util.List;

/**
 * Authenticated account principal with cluster binding and index/action permissions.
 */
public record AccountPrincipal(
        String username,
        String cluster,
        List<String> allowedIndices,
        boolean allowWrite,
        boolean allowAdmin
) {

    public boolean canPerform(RestAction action) {
        if (action == RestAction.INDEX_WRITE || action == RestAction.CLUSTER_WRITE) {
            return allowAdmin;
        }
        if (action.isWriteOperation()) {
            return allowWrite;
        }
        return true;
    }

    public boolean canAccessIndex(String index) {
        if (allowedIndices == null || allowedIndices.isEmpty()) {
            return false;
        }
        for (String pattern : allowedIndices) {
            if ("*".equals(pattern)) {
                return true;
            }
            if (pattern.endsWith("*")) {
                String prefix = pattern.substring(0, pattern.length() - 1);
                if (index.startsWith(prefix)) {
                    return true;
                }
            } else if (pattern.equals(index)) {
                return true;
            }
        }
        return false;
    }
}

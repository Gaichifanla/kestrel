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
        boolean allowAdmin,
        boolean allowMonitor
) {

    public AccountPrincipal(String username, String cluster, List<String> allowedIndices, boolean allowWrite, boolean allowAdmin) {
        this(username, cluster, allowedIndices, allowWrite, allowAdmin, allowAdmin);
    }

    public boolean canPerform(RestAction action) {
        return switch (action) {
            case UNKNOWN -> false; // Fail-closed when authentication is enabled
            case INDEX_WRITE, CLUSTER_WRITE -> allowAdmin;
            case CLUSTER_READ -> allowMonitor || allowAdmin;
            case INDEX_DOC, DELETE_DOC, BULK -> allowWrite || allowAdmin;
            case SEARCH, GET_DOC, INDEX_READ -> true;
        };
    }

    public boolean canAccessAllIndices() {
        return allowedIndices != null && allowedIndices.contains("*");
    }

    public boolean canAccessIndex(String index) {
        if (index == null || index.isEmpty() || allowedIndices == null || allowedIndices.isEmpty()) {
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

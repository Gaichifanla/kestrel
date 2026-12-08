package io.github.kestrel.core.cluster;

import io.github.kestrel.core.context.BackendNode;

/**
 * Resolved backend target containing the cluster name, chosen node, and optional pre-encoded Basic Auth header.
 */
public record ClusterTarget(String clusterName, BackendNode node, String basicAuthHeader) {

    public boolean hasBackendAuth() {
        return basicAuthHeader != null && !basicAuthHeader.isEmpty();
    }
}

package io.github.kestrel.core.cluster;

import io.github.kestrel.core.context.BackendNode;
import io.netty.handler.ssl.SslContext;

/**
 * Resolved backend target containing the cluster name, chosen node, optional pre-encoded Basic Auth header,
 * and optional Netty SslContext for HTTPS/TLS backends.
 */
public record ClusterTarget(String clusterName, BackendNode node, String basicAuthHeader, SslContext sslContext) {

    public ClusterTarget(String clusterName, BackendNode node, String basicAuthHeader) {
        this(clusterName, node, basicAuthHeader, null);
    }

    public boolean hasBackendAuth() {
        return basicAuthHeader != null && !basicAuthHeader.isEmpty();
    }

    public boolean isTlsEnabled() {
        return sslContext != null;
    }
}

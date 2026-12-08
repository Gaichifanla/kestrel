package io.github.kestrel.core.context;

import io.netty.util.AsciiString;

import java.util.Objects;

/**
 * Immutable backend Elasticsearch node with precomputed address and Netty Host header value.
 */
public final class BackendNode {

    private final String host;
    private final int port;
    private final String address;
    private final AsciiString hostHeader;

    public BackendNode(String host, int port) {
        this.host = Objects.requireNonNull(host, "host must not be null");
        this.port = port;
        this.address = host + ":" + port;
        this.hostHeader = AsciiString.cached(this.address);
    }

    public String host() {
        return host;
    }

    public int port() {
        return port;
    }

    public String address() {
        return address;
    }

    public AsciiString hostHeader() {
        return hostHeader;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof BackendNode other)) {
            return false;
        }
        return port == other.port && host.equals(other.host);
    }

    @Override
    public int hashCode() {
        return 31 * host.hashCode() + port;
    }

    @Override
    public String toString() {
        return address;
    }
}

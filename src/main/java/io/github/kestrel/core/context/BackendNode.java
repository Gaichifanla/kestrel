package io.github.kestrel.core.context;

public record BackendNode(String host, int port) {

    public String address() {
        return host + ":" + port;
    }
}

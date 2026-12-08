package io.github.kestrel.core.client;

import io.github.kestrel.core.context.BackendNode;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

public class RoundRobinLoadBalancer {

    private final List<BackendNode> nodes;
    private final AtomicInteger counter = new AtomicInteger(0);

    public RoundRobinLoadBalancer(List<BackendNode> nodes) {
        if (nodes == null || nodes.isEmpty()) {
            throw new IllegalArgumentException("Backend nodes must not be empty");
        }
        this.nodes = List.copyOf(nodes);
    }

    public BackendNode select() {
        if (nodes.size() == 1) {
            return nodes.get(0);
        }
        int idx = Math.floorMod(counter.getAndIncrement(), nodes.size());
        return nodes.get(idx);
    }

    public List<BackendNode> getNodes() {
        return nodes;
    }
}

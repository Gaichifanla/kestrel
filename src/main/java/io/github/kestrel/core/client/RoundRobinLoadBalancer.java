package io.github.kestrel.core.client;

import io.github.kestrel.core.context.BackendNode;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Health-aware round-robin load balancer.
 * Skips unhealthy nodes during selection and falls back to all nodes if every node is marked down.
 */
public class RoundRobinLoadBalancer {

    private final List<BackendNode> nodes;
    private final Set<BackendNode> unhealthyNodes = ConcurrentHashMap.newKeySet();
    private final AtomicInteger counter = new AtomicInteger(0);

    public RoundRobinLoadBalancer(List<BackendNode> nodes) {
        if (nodes == null || nodes.isEmpty()) {
            throw new IllegalArgumentException("Backend nodes must not be empty");
        }
        this.nodes = List.copyOf(nodes);
    }

    public BackendNode select() {
        int size = nodes.size();
        if (size == 1) {
            return nodes.get(0);
        }
        int start = Math.floorMod(counter.getAndIncrement(), size);
        for (int i = 0; i < size; i++) {
            BackendNode candidate = nodes.get((start + i) % size);
            if (!unhealthyNodes.contains(candidate)) {
                return candidate;
            }
        }
        // Fallback if all nodes are unhealthy
        return nodes.get(start);
    }

    public void markHealthy(BackendNode node) {
        unhealthyNodes.remove(node);
    }

    public void markUnhealthy(BackendNode node) {
        unhealthyNodes.add(node);
    }

    public boolean isHealthy(BackendNode node) {
        return !unhealthyNodes.contains(node);
    }

    public List<BackendNode> getNodes() {
        return nodes;
    }
}

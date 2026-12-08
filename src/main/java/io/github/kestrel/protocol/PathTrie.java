package io.github.kestrel.protocol;

import io.netty.handler.codec.http.QueryStringDecoder;

import java.util.HashMap;
import java.util.Map;

/**
 * Lightweight, lock-free-on-read prefix tree for matching Elasticsearch REST path templates
 * (e.g. "/{index}/_search", "/{index}/{type}/{id}/_update", "/_cluster/**").
 * Priority order per segment: exact literal > named wildcard ({param}) > catch-all (**).
 */
public class PathTrie<T> {

    public record Match<T>(T value, Map<String, String> params) {
    }

    private final Node<T> root = new Node<>();

    public void insert(String template, T value) {
        String[] segments = splitTrimmed(template);
        Node<T> current = root;
        for (String seg : segments) {
            if ("**".equals(seg)) {
                if (current.catchAllChild == null) {
                    current.catchAllChild = new Node<>();
                }
                current = current.catchAllChild;
                break;
            } else if (seg.startsWith("{") && seg.endsWith("}")) {
                String paramName = seg.substring(1, seg.length() - 1);
                if (current.wildcardChild == null) {
                    current.wildcardChild = new Node<>();
                    current.wildcardParamName = paramName;
                }
                current = current.wildcardChild;
            } else {
                current = current.literalChildren.computeIfAbsent(seg, k -> new Node<>());
            }
        }
        current.value = value;
    }

    public Match<T> retrieve(String[] segments) {
        Map<String, String> params = new HashMap<>(4);
        T matched = retrieveNode(root, segments, 0, params);
        return matched != null ? new Match<>(matched, params) : null;
    }

    private T retrieveNode(Node<T> node, String[] segments, int idx, Map<String, String> params) {
        if (idx == segments.length) {
            if (node.value != null) {
                return node.value;
            }
            if (node.catchAllChild != null && node.catchAllChild.value != null) {
                return node.catchAllChild.value;
            }
            return null;
        }

        String seg = segments[idx];

        // 1. Exact literal match (highest priority)
        Node<T> literal = node.literalChildren.get(seg);
        if (literal != null) {
            T result = retrieveNode(literal, segments, idx + 1, params);
            if (result != null) {
                return result;
            }
        }

        // 2. Named parameter wildcard ({index}, {type}, {id})
        // Do not let a system segment starting with "_" match {index} unless it is "_all"
        if (node.wildcardChild != null) {
            boolean blockedBySystemPrefix = "index".equals(node.wildcardParamName) && seg.startsWith("_") && !"_all".equals(seg);
            boolean blockedByEndpointSegment = ("type".equals(node.wildcardParamName) || "id".equals(node.wildcardParamName)) && seg.startsWith("_");
            if (!blockedBySystemPrefix && !blockedByEndpointSegment) {
                String prev = params.put(node.wildcardParamName, seg);
                T result = retrieveNode(node.wildcardChild, segments, idx + 1, params);
                if (result != null) {
                    return result;
                }
                if (prev == null) {
                    params.remove(node.wildcardParamName);
                } else {
                    params.put(node.wildcardParamName, prev);
                }
            }
        }

        // 3. Catch-all suffix (**)
        if (node.catchAllChild != null && node.catchAllChild.value != null) {
            return node.catchAllChild.value;
        }

        return null;
    }

    static String[] splitTrimmed(String path) {
        int start = 0;
        int end = path.length();
        while (start < end && path.charAt(start) == '/') {
            start++;
        }
        while (end > start && path.charAt(end - 1) == '/') {
            end--;
        }
        if (start >= end) {
            return new String[0];
        }

        int count = 1;
        for (int i = start; i < end; i++) {
            if (path.charAt(i) == '/' && i + 1 < end && path.charAt(i + 1) != '/') {
                count++;
            }
        }
        String[] parts = new String[count];
        int partIdx = 0;
        int segStart = start;
        for (int i = start; i < end; i++) {
            if (path.charAt(i) == '/') {
                if (i > segStart) {
                    parts[partIdx++] = decodeSegment(path.substring(segStart, i));
                }
                segStart = i + 1;
            }
        }
        if (segStart < end) {
            parts[partIdx] = decodeSegment(path.substring(segStart, end));
        }
        return parts;
    }

    private static String decodeSegment(String raw) {
        if (raw.indexOf('%') < 0) {
            return raw;
        }
        try {
            return QueryStringDecoder.decodeComponent(raw);
        } catch (IllegalArgumentException e) {
            return raw;
        }
    }

    private static final class Node<T> {
        final Map<String, Node<T>> literalChildren = new HashMap<>(4);
        String wildcardParamName;
        Node<T> wildcardChild;
        Node<T> catchAllChild;
        T value;
    }
}

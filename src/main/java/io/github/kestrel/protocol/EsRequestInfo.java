package io.github.kestrel.protocol;

import java.util.List;

/**
 * Structured Elasticsearch request metadata parsed from HTTP method and URI.
 */
public record EsRequestInfo(
        EsAction action,
        List<String> indices,
        boolean wildcardIndex,
        String rawPath,
        String endpoint
) {

    public boolean hasIndices() {
        return !indices.isEmpty();
    }
}

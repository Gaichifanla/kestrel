package io.github.kestrel.protocol;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.github.kestrel.config.ProxyConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;

import java.io.IOException;
import java.util.Optional;

/**
 * Streaming, zero-DOM Elasticsearch _search DSL inspector.
 * Uses Jackson JsonParser to scan tokens on the fly and short-circuit immediately on violations.
 */
public final class SearchDslInspector {

    private static final JsonFactory JSON_FACTORY = new JsonFactory();

    private SearchDslInspector() {
    }

    /**
     * Inspects a search request body ByteBuf without altering its readerIndex.
     *
     * @return Optional violation reason if blocked, or empty if allowed.
     */
    public static Optional<String> inspect(ByteBuf body, ProxyConfig.GuardConfig cfg) {
        if (body == null || !body.isReadable()) {
            return Optional.empty();
        }
        ByteBuf slice = body.duplicate();
        try (JsonParser parser = JSON_FACTORY.createParser(new ByteBufInputStream(slice))) {
            return scanTokens(parser, cfg);
        } catch (IOException e) {
            // Let Elasticsearch report syntax errors for malformed JSON
            return Optional.empty();
        }
    }

    private static Optional<String> scanTokens(JsonParser parser, ProxyConfig.GuardConfig cfg) throws IOException {
        int depth = 0;
        int from = 0;
        int size = 10;
        boolean hasFrom = false;
        boolean hasSize = false;

        JsonToken token;
        while ((token = parser.nextToken()) != null) {
            if (token == JsonToken.START_OBJECT) {
                depth++;
                continue;
            }
            if (token == JsonToken.END_OBJECT) {
                depth--;
                continue;
            }
            if (token != JsonToken.FIELD_NAME) {
                continue;
            }

            String fieldName = parser.currentName();

            // Top-level pagination checks: from & size
            if (depth == 1 && "from".equals(fieldName)) {
                JsonToken valToken = parser.nextToken();
                if (valToken != null && valToken.isNumeric()) {
                    from = parser.getIntValue();
                    hasFrom = true;
                    Optional<String> violation = checkPagination(from, size, hasFrom, hasSize, cfg);
                    if (violation.isPresent()) {
                        return violation;
                    }
                }
                continue;
            }

            if (depth == 1 && "size".equals(fieldName)) {
                JsonToken valToken = parser.nextToken();
                if (valToken != null && valToken.isNumeric()) {
                    size = parser.getIntValue();
                    hasSize = true;
                    Optional<String> violation = checkPagination(from, size, hasFrom, hasSize, cfg);
                    if (violation.isPresent()) {
                        return violation;
                    }
                }
                continue;
            }

            // Deep check: leading wildcard inside "wildcard" query clause
            if (cfg.isBlockLeadingWildcard() && "wildcard".equals(fieldName)) {
                Optional<String> violation = inspectWildcardClause(parser);
                if (violation.isPresent()) {
                    return violation;
                }
            }
        }
        return Optional.empty();
    }

    private static Optional<String> checkPagination(int from, int size, boolean hasFrom, boolean hasSize, ProxyConfig.GuardConfig cfg) {
        if (hasSize && cfg.getMaxSize() > 0 && size > cfg.getMaxSize()) {
            return Optional.of("Search 'size' (" + size + ") exceeds maximum allowed limit (" + cfg.getMaxSize() + ")");
        }
        if ((hasFrom || hasSize) && cfg.getMaxFromPlusSize() > 0 && ((long) from + size) > cfg.getMaxFromPlusSize()) {
            return Optional.of("Deep pagination blocked: 'from + size' (" + ((long) from + size) + ") exceeds limit (" + cfg.getMaxFromPlusSize() + ")");
        }
        return Optional.empty();
    }

    /**
     * Supports both ES wildcard forms:
     *   1) {"wildcard": {"field": "*abc"}}
     *   2) {"wildcard": {"field": {"value": "*abc"}}} or {"wildcard": {"field": {"wildcard": "*abc"}}}
     */
    private static Optional<String> inspectWildcardClause(JsonParser parser) throws IOException {
        JsonToken next = parser.nextToken();
        if (next != JsonToken.START_OBJECT) {
            return Optional.empty();
        }

        int localDepth = 1;
        while (localDepth > 0) {
            JsonToken t = parser.nextToken();
            if (t == null) {
                break;
            }
            if (t == JsonToken.START_OBJECT) {
                localDepth++;
            } else if (t == JsonToken.END_OBJECT) {
                localDepth--;
            } else if (t == JsonToken.VALUE_STRING) {
                String pattern = parser.getText();
                if (isLeadingWildcard(pattern)) {
                    return Optional.of("Leading wildcard query is forbidden: '" + pattern + "'");
                }
            }
        }
        return Optional.empty();
    }

    private static boolean isLeadingWildcard(String pattern) {
        return pattern != null && !pattern.isEmpty() && (pattern.charAt(0) == '*' || pattern.charAt(0) == '?');
    }
}

package io.github.kestrel.protocol;

import io.netty.handler.codec.http.HttpMethod;

import java.util.ArrayList;
import java.util.List;

/**
 * Lightweight, regex-free parser that extracts Elasticsearch action and target indices
 * from HTTP requests across Elasticsearch 6, 7, and 8.
 */
public final class EsRequestParser {

    private EsRequestParser() {
    }

    public static EsRequestInfo parse(HttpMethod method, String uri) {
        String path = stripQueryString(uri);
        String trimmed = trimSlashes(path);
        if (trimmed.isEmpty()) {
            return new EsRequestInfo(EsAction.CLUSTER_READ, List.of(), false, "/", "");
        }

        String[] segments = splitPath(trimmed);
        String first = segments[0];

        // Case 1: "_all" acts as a wildcard index target (e.g. DELETE /_all, GET /_all/_search)
        if ("_all".equals(first)) {
            return parseIndexedRequest(method, path, List.of("_all"), true, segments);
        }

        // Case 2: System/global endpoint starting with "_" (e.g. /_search, /_bulk, /_cluster/health, /_xpack/sql)
        if (first.startsWith("_")) {
            String second = segments.length >= 2 ? segments[1] : "";
            String endpoint = second.isEmpty() ? first : first + "/" + second;
            EsAction action = resolveGlobalAction(method, first, second, segments);
            return new EsRequestInfo(action, List.of(), false, path, endpoint);
        }

        // Case 3: Index-scoped request (ES 6 / 7 / 8)
        List<String> indices = parseIndices(first);
        boolean wildcard = hasWildcard(indices);
        return parseIndexedRequest(method, path, indices, wildcard, segments);
    }

    private static EsRequestInfo parseIndexedRequest(HttpMethod method, String path, List<String> indices, boolean wildcard, String[] segments) {
        // 1 segment: /<index>
        if (segments.length == 1) {
            EsAction action = isReadMethod(method) ? EsAction.INDEX_READ : EsAction.INDEX_WRITE;
            return new EsRequestInfo(action, indices, wildcard, path, "");
        }

        String second = segments[1];

        // Standard ES 7/8 (and ES 6 index-level) endpoint starting with "_": /<index>/_search, /<index>/_doc/1, /<index>/_mapping
        if (second.startsWith("_")) {
            EsAction action = resolveIndexedEndpoint(method, second);
            return new EsRequestInfo(action, indices, wildcard, path, second);
        }

        // ES 6 legacy typed routes:
        //   2 segments: POST /<index>/<type> (auto-id index doc)
        //   3 segments: /<index>/<type>/_search, /<index>/<type>/_bulk, or /<index>/<type>/<id>
        //   4 segments: /<index>/<type>/<id>/_update, /<index>/<type>/<id>/_create, /<index>/<type>/<id>/_source
        if (segments.length == 2) {
            EsAction action = HttpMethod.POST.equals(method) ? EsAction.INDEX_DOC : resolveDocumentAction(method);
            return new EsRequestInfo(action, indices, wildcard, path, second);
        }

        String third = segments[2];
        if (third.startsWith("_")) {
            EsAction action = resolveIndexedEndpoint(method, third);
            return new EsRequestInfo(action, indices, wildcard, path, third);
        }

        if (segments.length >= 4 && segments[3].startsWith("_")) {
            String tailEndpoint = segments[3];
            EsAction action = resolveIndexedEndpoint(method, tailEndpoint);
            return new EsRequestInfo(action, indices, wildcard, path, tailEndpoint);
        }

        // /<index>/<type>/<id>
        return new EsRequestInfo(resolveDocumentAction(method), indices, wildcard, path, second);
    }

    private static EsAction resolveGlobalAction(HttpMethod method, String firstSegment, String secondSegment, String[] segments) {
        if ("_xpack".equals(firstSegment)) {
            return resolveXPackAction(method, secondSegment, segments);
        }
        return switch (firstSegment) {
            case "_search", "_msearch", "_count", "_sql", "_eql", "_query", "_async_search", "_knn_search", "_pit", "_field_caps", "_rank_eval" -> EsAction.SEARCH;
            case "_bulk" -> EsAction.BULK;
            case "_mget", "_mtermvectors" -> EsAction.GET_DOC;
            case "_reindex" -> EsAction.INDEX_DOC;
            case "_cat" -> EsAction.CLUSTER_READ;
            case "_cluster", "_nodes", "_tasks", "_ilm", "_slm", "_index_template", "_component_template", "_template",
                    "_aliases", "_snapshot", "_ingest", "_security", "_scripts", "_synonyms", "_data_stream", "_dangling",
                    "_remote", "_resolve", "_autoscaling", "_license", "_features",
                    "_watcher", "_ml", "_monitoring", "_rollup", "_transform", "_enrich", "_ccr", "_ssl",
                    "_migration", "_searchable_snapshots", "_fleet", "_inference", "_graph", "_connector" ->
                    isReadMethod(method) ? EsAction.CLUSTER_READ : EsAction.CLUSTER_WRITE;
            default -> EsAction.UNKNOWN;
        };
    }

    private static EsAction resolveXPackAction(HttpMethod method, String secondSegment, String[] segments) {
        if ("sql".equals(secondSegment) || "eql".equals(secondSegment) || "async_search".equals(secondSegment)) {
            return EsAction.SEARCH;
        }
        if ("monitoring".equals(secondSegment) && segments.length >= 3 && "_bulk".equals(segments[2])) {
            return EsAction.BULK;
        }
        return isReadMethod(method) ? EsAction.CLUSTER_READ : EsAction.CLUSTER_WRITE;
    }

    private static EsAction resolveIndexedEndpoint(HttpMethod method, String endpoint) {
        return switch (endpoint) {
            case "_search", "_msearch", "_count", "_validate", "_explain", "_field_caps", "_knn_search", "_pit", "_async_search", "_rank_eval" -> EsAction.SEARCH;
            case "_bulk" -> EsAction.BULK;
            case "_mget", "_source", "_termvectors", "_mtermvectors" -> EsAction.GET_DOC;
            case "_delete_by_query" -> EsAction.DELETE_DOC;
            case "_create", "_update", "_update_by_query" -> EsAction.INDEX_DOC;
            case "_doc" -> resolveDocumentAction(method);
            case "_mapping", "_mappings", "_settings", "_alias", "_aliases", "_stats", "_segments", "_recovery",
                    "_shard_stores", "_analyze", "_disk_usage", "_field_usage_stats", "_resolve" ->
                    isReadMethod(method) ? EsAction.INDEX_READ : EsAction.INDEX_WRITE;
            case "_refresh", "_flush", "_open", "_close", "_forcemerge", "_cache", "_shrink", "_split", "_clone",
                    "_rollover", "_block", "_reload_search_analyzers", "_unfreeze", "_freeze" -> EsAction.INDEX_WRITE;
            default -> EsAction.UNKNOWN;
        };
    }

    private static EsAction resolveDocumentAction(HttpMethod method) {
        if (isReadMethod(method)) {
            return EsAction.GET_DOC;
        }
        if (HttpMethod.DELETE.equals(method)) {
            return EsAction.DELETE_DOC;
        }
        return EsAction.INDEX_DOC;
    }

    private static boolean isReadMethod(HttpMethod method) {
        return HttpMethod.GET.equals(method) || HttpMethod.HEAD.equals(method);
    }

    private static String stripQueryString(String uri) {
        if (uri == null || uri.isEmpty()) {
            return "/";
        }
        int queryIdx = uri.indexOf('?');
        return queryIdx >= 0 ? uri.substring(0, queryIdx) : uri;
    }

    private static String trimSlashes(String path) {
        int start = 0;
        int end = path.length();
        while (start < end && path.charAt(start) == '/') {
            start++;
        }
        while (end > start && path.charAt(end - 1) == '/') {
            end--;
        }
        return path.substring(start, end);
    }

    private static String[] splitPath(String trimmed) {
        List<String> parts = new ArrayList<>(4);
        int start = 0;
        int len = trimmed.length();
        for (int i = 0; i < len; i++) {
            if (trimmed.charAt(i) == '/') {
                if (i > start) {
                    parts.add(trimmed.substring(start, i));
                }
                start = i + 1;
            }
        }
        if (start < len) {
            parts.add(trimmed.substring(start));
        }
        return parts.toArray(String[]::new);
    }

    private static List<String> parseIndices(String indexExpr) {
        if (indexExpr.indexOf(',') < 0) {
            return List.of(indexExpr);
        }
        List<String> result = new ArrayList<>(4);
        int start = 0;
        int len = indexExpr.length();
        for (int i = 0; i < len; i++) {
            if (indexExpr.charAt(i) == ',') {
                if (i > start) {
                    result.add(indexExpr.substring(start, i));
                }
                start = i + 1;
            }
        }
        if (start < len) {
            result.add(indexExpr.substring(start));
        }
        return List.copyOf(result);
    }

    private static boolean hasWildcard(List<String> indices) {
        for (String index : indices) {
            if (index.indexOf('*') >= 0 || "_all".equals(index)) {
                return true;
            }
        }
        return false;
    }
}

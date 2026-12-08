package io.github.kestrel.protocol;

import io.netty.handler.codec.http.HttpMethod;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * Declarative PathTrie-based Elasticsearch REST request classifier supporting ES 6, 7, 8 and X-Pack routes.
 */
public final class RequestClassifier {

    private record RouteRule(Function<HttpMethod, RestAction> actionResolver, String fixedEndpoint) {
    }

    private static final PathTrie<RouteRule> ROUTE_TRIE = new PathTrie<>();

    static {
        // Root
        register("/", m -> RestAction.CLUSTER_READ, "");

        // Global search & document endpoints
        registerGlobalSearch("_search", "_msearch", "_count", "_sql", "_eql", "_query", "_async_search", "_knn_search", "_pit", "_field_caps", "_rank_eval");
        register("/_bulk", m -> RestAction.BULK, "_bulk");
        register("/_mget", m -> RestAction.GET_DOC, "_mget");
        register("/_mtermvectors", m -> RestAction.GET_DOC, "_mtermvectors");
        register("/_reindex", m -> RestAction.INDEX_DOC, "_reindex");

        // Global cluster / cat / X-Pack endpoints
        register("/_cat/**", m -> RestAction.CLUSTER_READ, "_cat");
        register("/_xpack/sql", m -> RestAction.SEARCH, "_xpack/sql");
        register("/_xpack/eql", m -> RestAction.SEARCH, "_xpack/eql");
        register("/_xpack/async_search/**", m -> RestAction.SEARCH, "_xpack/async_search");
        register("/_xpack/monitoring/_bulk", m -> RestAction.BULK, "_xpack/monitoring");
        register("/_xpack/**", m -> isReadMethod(m) ? RestAction.CLUSTER_READ : RestAction.CLUSTER_WRITE, "_xpack");

        registerClusterAdmin("_cluster", "_nodes", "_tasks", "_ilm", "_slm", "_index_template", "_component_template", "_template",
                "_aliases", "_snapshot", "_ingest", "_security", "_scripts", "_synonyms", "_data_stream", "_dangling",
                "_remote", "_resolve", "_autoscaling", "_license", "_features",
                "_watcher", "_ml", "_monitoring", "_rollup", "_transform", "_enrich", "_ccr", "_ssl",
                "_migration", "_searchable_snapshots", "_fleet", "_inference", "_graph", "_connector");

        // Index-level root: /<index>
        register("/{index}", m -> isReadMethod(m) ? RestAction.INDEX_READ : RestAction.INDEX_WRITE, "");

        // Index-scoped search / bulk / doc endpoints (ES 7 & 8 + ES 6 index-level)
        registerIndexedSearch("_search", "_msearch", "_count", "_validate", "_explain", "_field_caps", "_knn_search", "_pit", "_async_search", "_rank_eval");
        register("/{index}/_bulk", m -> RestAction.BULK, "_bulk");
        register("/{index}/_mget", m -> RestAction.GET_DOC, "_mget");
        register("/{index}/_source/{id}", m -> RestAction.GET_DOC, "_source");
        register("/{index}/_termvectors/**", m -> RestAction.GET_DOC, "_termvectors");
        register("/{index}/_mtermvectors", m -> RestAction.GET_DOC, "_mtermvectors");
        register("/{index}/_doc", RequestClassifier::resolveDocAction, "_doc");
        register("/{index}/_doc/{id}", RequestClassifier::resolveDocAction, "_doc");
        register("/{index}/_create/{id}", m -> RestAction.INDEX_DOC, "_create");
        register("/{index}/_update/{id}", m -> RestAction.INDEX_DOC, "_update");
        register("/{index}/_update_by_query", m -> RestAction.INDEX_DOC, "_update_by_query");
        register("/{index}/_delete_by_query", m -> RestAction.DELETE_DOC, "_delete_by_query");

        // Index admin endpoints (read/write aware)
        registerIndexedReadWrite("_mapping", "_mappings", "_settings", "_alias", "_aliases", "_stats", "_segments", "_recovery",
                "_shard_stores", "_analyze", "_disk_usage", "_field_usage_stats", "_resolve");
        registerIndexedWriteOnly("_refresh", "_flush", "_open", "_close", "_forcemerge", "_cache", "_shrink", "_split", "_clone",
                "_rollover", "_block", "_reload_search_analyzers", "_unfreeze", "_freeze");

        // ES 6 legacy typed routes: /{index}/{type}/...
        register("/{index}/{type}", m -> HttpMethod.POST.equals(m) ? RestAction.INDEX_DOC : resolveDocAction(m), "");
        register("/{index}/{type}/_search", m -> RestAction.SEARCH, "_search");
        register("/{index}/{type}/_msearch", m -> RestAction.SEARCH, "_msearch");
        register("/{index}/{type}/_count", m -> RestAction.SEARCH, "_count");
        register("/{index}/{type}/_validate/**", m -> RestAction.SEARCH, "_validate");
        register("/{index}/{type}/_bulk", m -> RestAction.BULK, "_bulk");
        register("/{index}/{type}/_mget", m -> RestAction.GET_DOC, "_mget");
        register("/{index}/{type}/_delete_by_query", m -> RestAction.DELETE_DOC, "_delete_by_query");
        register("/{index}/{type}/_update_by_query", m -> RestAction.INDEX_DOC, "_update_by_query");
        register("/{index}/{type}/{id}", RequestClassifier::resolveDocAction, "");
        register("/{index}/{type}/{id}/_update", m -> RestAction.INDEX_DOC, "_update");
        register("/{index}/{type}/{id}/_create", m -> RestAction.INDEX_DOC, "_create");
        register("/{index}/{type}/{id}/_source", m -> RestAction.GET_DOC, "_source");
        register("/{index}/{type}/{id}/_explain", m -> RestAction.SEARCH, "_explain");
        register("/{index}/{type}/{id}/_termvectors", m -> RestAction.GET_DOC, "_termvectors");
    }

    private RequestClassifier() {
    }

    public static RequestDescriptor classify(HttpMethod method, String uri) {
        String rawPath = stripQueryString(uri);
        String[] segments = PathTrie.splitTrimmed(rawPath);

        PathTrie.Match<RouteRule> match = ROUTE_TRIE.retrieve(segments);
        if (match == null) {
            return new RequestDescriptor(RestAction.UNKNOWN, List.of(), false, rawPath, buildFallbackEndpoint(segments));
        }

        RouteRule rule = match.value();
        RestAction action = rule.actionResolver().apply(method);
        String indexExpr = match.params().get("index");
        List<String> indices = indexExpr != null ? parseIndices(indexExpr) : List.of();
        boolean wildcard = hasWildcard(indices);
        String endpoint = resolveEndpointLabel(rule.fixedEndpoint(), segments, indexExpr != null);
        return new RequestDescriptor(action, indices, wildcard, rawPath, endpoint);
    }

    private static void register(String template, Function<HttpMethod, RestAction> resolver, String endpoint) {
        ROUTE_TRIE.insert(template, new RouteRule(resolver, endpoint));
    }

    private static void registerGlobalSearch(String... endpoints) {
        for (String ep : endpoints) {
            register("/" + ep, m -> RestAction.SEARCH, ep);
            register("/" + ep + "/**", m -> RestAction.SEARCH, ep);
        }
    }

    private static void registerClusterAdmin(String... prefixes) {
        for (String prefix : prefixes) {
            register("/" + prefix, m -> isReadMethod(m) ? RestAction.CLUSTER_READ : RestAction.CLUSTER_WRITE, prefix);
            register("/" + prefix + "/**", m -> isReadMethod(m) ? RestAction.CLUSTER_READ : RestAction.CLUSTER_WRITE, prefix);
        }
    }

    private static void registerIndexedSearch(String... endpoints) {
        for (String ep : endpoints) {
            register("/{index}/" + ep, m -> RestAction.SEARCH, ep);
            register("/{index}/" + ep + "/**", m -> RestAction.SEARCH, ep);
        }
    }

    private static void registerIndexedReadWrite(String... endpoints) {
        for (String ep : endpoints) {
            register("/{index}/" + ep, m -> isReadMethod(m) ? RestAction.INDEX_READ : RestAction.INDEX_WRITE, ep);
            register("/{index}/" + ep + "/**", m -> isReadMethod(m) ? RestAction.INDEX_READ : RestAction.INDEX_WRITE, ep);
        }
    }

    private static void registerIndexedWriteOnly(String... endpoints) {
        for (String ep : endpoints) {
            register("/{index}/" + ep, m -> RestAction.INDEX_WRITE, ep);
            register("/{index}/" + ep + "/**", m -> RestAction.INDEX_WRITE, ep);
        }
    }

    private static RestAction resolveDocAction(HttpMethod method) {
        if (isReadMethod(method)) {
            return RestAction.GET_DOC;
        }
        if (HttpMethod.DELETE.equals(method)) {
            return RestAction.DELETE_DOC;
        }
        return RestAction.INDEX_DOC;
    }

    private static boolean isReadMethod(HttpMethod method) {
        return HttpMethod.GET.equals(method) || HttpMethod.HEAD.equals(method);
    }

    private static String resolveEndpointLabel(String fixedEndpoint, String[] segments, boolean hasIndex) {
        if (!hasIndex && segments.length >= 2 && segments[0].startsWith("_")) {
            return segments[0] + "/" + segments[1];
        }
        return fixedEndpoint;
    }

    private static String buildFallbackEndpoint(String[] segments) {
        if (segments.length == 0) {
            return "";
        }
        return segments.length >= 2 ? segments[0] + "/" + segments[1] : segments[0];
    }

    private static String stripQueryString(String uri) {
        if (uri == null || uri.isEmpty()) {
            return "/";
        }
        int queryIdx = uri.indexOf('?');
        return queryIdx >= 0 ? uri.substring(0, queryIdx) : uri;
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

package io.github.kestrel.protocol;

import io.netty.handler.codec.http.HttpMethod;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RequestClassifierTest {

    @Test
    void shouldDistinguishClusterReadAndWrite() {
        RequestDescriptor root = RequestClassifier.classify(HttpMethod.GET, "/");
        assertEquals(RestAction.CLUSTER_READ, root.action());
        assertTrue(root.action().isReadOnly());

        RequestDescriptor health = RequestClassifier.classify(HttpMethod.GET, "/_cluster/health?wait_for_status=yellow");
        assertEquals(RestAction.CLUSTER_READ, health.action());
        assertEquals("_cluster/health", health.endpoint());

        RequestDescriptor catIndices = RequestClassifier.classify(HttpMethod.GET, "/_cat/indices?v");
        assertEquals(RestAction.CLUSTER_READ, catIndices.action());

        RequestDescriptor updateSettings = RequestClassifier.classify(HttpMethod.PUT, "/_cluster/settings");
        assertEquals(RestAction.CLUSTER_WRITE, updateSettings.action());
        assertTrue(updateSettings.action().isWriteOperation());

        RequestDescriptor putTemplate = RequestClassifier.classify(HttpMethod.PUT, "/_index_template/logs_tpl");
        assertEquals(RestAction.CLUSTER_WRITE, putTemplate.action());
    }

    @Test
    void shouldDistinguishIndexReadAndWrite() {
        RequestDescriptor getMapping = RequestClassifier.classify(HttpMethod.GET, "/orders/_mapping");
        assertEquals(RestAction.INDEX_READ, getMapping.action());
        assertTrue(getMapping.action().isReadOnly());

        RequestDescriptor putMapping = RequestClassifier.classify(HttpMethod.PUT, "/orders/_mapping");
        assertEquals(RestAction.INDEX_WRITE, putMapping.action());
        assertTrue(putMapping.action().isWriteOperation());

        RequestDescriptor createIndex = RequestClassifier.classify(HttpMethod.PUT, "/orders");
        assertEquals(RestAction.INDEX_WRITE, createIndex.action());

        RequestDescriptor getIndex = RequestClassifier.classify(HttpMethod.GET, "/orders");
        assertEquals(RestAction.INDEX_READ, getIndex.action());

        RequestDescriptor deleteWildcard = RequestClassifier.classify(HttpMethod.DELETE, "/*");
        assertEquals(RestAction.INDEX_WRITE, deleteWildcard.action());
        assertTrue(deleteWildcard.wildcardIndex());

        RequestDescriptor deleteAll = RequestClassifier.classify(HttpMethod.DELETE, "/_all");
        assertEquals(RestAction.INDEX_WRITE, deleteAll.action());
        assertTrue(deleteAll.wildcardIndex());
    }

    @Test
    void shouldSupportEs6LegacyTypedRoutes() {
        RequestDescriptor es6Search = RequestClassifier.classify(HttpMethod.POST, "/orders/order/_search");
        assertEquals(RestAction.SEARCH, es6Search.action());
        assertEquals(List.of("orders"), es6Search.indices());
        assertEquals("_search", es6Search.endpoint());

        RequestDescriptor es6Bulk = RequestClassifier.classify(HttpMethod.POST, "/orders/order/_bulk");
        assertEquals(RestAction.BULK, es6Bulk.action());

        RequestDescriptor es6AutoIdWrite = RequestClassifier.classify(HttpMethod.POST, "/orders/order");
        assertEquals(RestAction.INDEX_DOC, es6AutoIdWrite.action());

        RequestDescriptor es6PutDoc = RequestClassifier.classify(HttpMethod.PUT, "/orders/order/1001");
        assertEquals(RestAction.INDEX_DOC, es6PutDoc.action());

        RequestDescriptor es6GetDoc = RequestClassifier.classify(HttpMethod.GET, "/orders/order/1001");
        assertEquals(RestAction.GET_DOC, es6GetDoc.action());

        RequestDescriptor es6DeleteDoc = RequestClassifier.classify(HttpMethod.DELETE, "/orders/order/1001");
        assertEquals(RestAction.DELETE_DOC, es6DeleteDoc.action());

        RequestDescriptor es6UpdateDoc = RequestClassifier.classify(HttpMethod.POST, "/orders/order/1001/_update");
        assertEquals(RestAction.INDEX_DOC, es6UpdateDoc.action());

        RequestDescriptor es6Source = RequestClassifier.classify(HttpMethod.GET, "/orders/order/1001/_source");
        assertEquals(RestAction.GET_DOC, es6Source.action());
    }

    @Test
    void shouldSupportEs7AndEs8Routes() {
        RequestDescriptor knn = RequestClassifier.classify(HttpMethod.POST, "/vectors/_knn_search");
        assertEquals(RestAction.SEARCH, knn.action());

        RequestDescriptor pit = RequestClassifier.classify(HttpMethod.POST, "/orders/_pit?keep_alive=1m");
        assertEquals(RestAction.SEARCH, pit.action());

        RequestDescriptor putDoc = RequestClassifier.classify(HttpMethod.PUT, "/orders/_doc/123");
        assertEquals(RestAction.INDEX_DOC, putDoc.action());

        RequestDescriptor getDoc = RequestClassifier.classify(HttpMethod.GET, "/orders/_doc/123");
        assertEquals(RestAction.GET_DOC, getDoc.action());

        RequestDescriptor deleteByQuery = RequestClassifier.classify(HttpMethod.POST, "/orders/_delete_by_query");
        assertEquals(RestAction.DELETE_DOC, deleteByQuery.action());

        RequestDescriptor multiIndex = RequestClassifier.classify(HttpMethod.GET, "/orders-01,orders-02/_search");
        assertEquals(RestAction.SEARCH, multiIndex.action());
        assertEquals(List.of("orders-01", "orders-02"), multiIndex.indices());
        assertFalse(multiIndex.wildcardIndex());
    }

    @Test
    void shouldSupportXPackEndpointsAcrossVersions() {
        RequestDescriptor es6XpackSql = RequestClassifier.classify(HttpMethod.POST, "/_xpack/sql?format=json");
        assertEquals(RestAction.SEARCH, es6XpackSql.action());

        RequestDescriptor es6XpackSecurity = RequestClassifier.classify(HttpMethod.PUT, "/_xpack/security/user/admin");
        assertEquals(RestAction.CLUSTER_WRITE, es6XpackSecurity.action());

        RequestDescriptor es6XpackMonitorBulk = RequestClassifier.classify(HttpMethod.POST, "/_xpack/monitoring/_bulk");
        assertEquals(RestAction.BULK, es6XpackMonitorBulk.action());

        RequestDescriptor es8Esql = RequestClassifier.classify(HttpMethod.POST, "/_query");
        assertEquals(RestAction.SEARCH, es8Esql.action());

        RequestDescriptor ilmGet = RequestClassifier.classify(HttpMethod.GET, "/_ilm/policy/logs-policy");
        assertEquals(RestAction.CLUSTER_READ, ilmGet.action());

        RequestDescriptor watcherPut = RequestClassifier.classify(HttpMethod.PUT, "/_watcher/watch/cpu_alert");
        assertEquals(RestAction.CLUSTER_WRITE, watcherPut.action());

        RequestDescriptor ccrFollow = RequestClassifier.classify(HttpMethod.PUT, "/_ccr/auto_follow/pattern1");
        assertEquals(RestAction.CLUSTER_WRITE, ccrFollow.action());
    }

    @Test
    void shouldDecodePercentEncodedWildcardsAndCommas() {
        RequestDescriptor encodedStar = RequestClassifier.classify(HttpMethod.DELETE, "/%2A");
        assertEquals(RestAction.INDEX_WRITE, encodedStar.action());
        assertTrue(encodedStar.wildcardIndex());
        assertEquals(List.of("*"), encodedStar.indices());

        RequestDescriptor encodedComma = RequestClassifier.classify(HttpMethod.GET, "/orders%2Clogs-*/_search");
        assertEquals(RestAction.SEARCH, encodedComma.action());
        assertTrue(encodedComma.wildcardIndex());
        assertEquals(List.of("orders", "logs-*"), encodedComma.indices());
    }
}

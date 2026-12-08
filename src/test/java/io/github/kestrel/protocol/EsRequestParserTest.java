package io.github.kestrel.protocol;

import io.netty.handler.codec.http.HttpMethod;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EsRequestParserTest {

    @Test
    void shouldDistinguishClusterReadAndWrite() {
        EsRequestInfo root = EsRequestParser.parse(HttpMethod.GET, "/");
        assertEquals(EsAction.CLUSTER_READ, root.action());
        assertTrue(root.action().isReadOnly());

        EsRequestInfo health = EsRequestParser.parse(HttpMethod.GET, "/_cluster/health?wait_for_status=yellow");
        assertEquals(EsAction.CLUSTER_READ, health.action());
        assertEquals("_cluster/health", health.endpoint());

        EsRequestInfo catIndices = EsRequestParser.parse(HttpMethod.GET, "/_cat/indices?v");
        assertEquals(EsAction.CLUSTER_READ, catIndices.action());

        EsRequestInfo updateSettings = EsRequestParser.parse(HttpMethod.PUT, "/_cluster/settings");
        assertEquals(EsAction.CLUSTER_WRITE, updateSettings.action());
        assertTrue(updateSettings.action().isWriteOperation());

        EsRequestInfo putTemplate = EsRequestParser.parse(HttpMethod.PUT, "/_index_template/logs_tpl");
        assertEquals(EsAction.CLUSTER_WRITE, putTemplate.action());
    }

    @Test
    void shouldDistinguishIndexReadAndWrite() {
        EsRequestInfo getMapping = EsRequestParser.parse(HttpMethod.GET, "/orders/_mapping");
        assertEquals(EsAction.INDEX_READ, getMapping.action());
        assertTrue(getMapping.action().isReadOnly());

        EsRequestInfo putMapping = EsRequestParser.parse(HttpMethod.PUT, "/orders/_mapping");
        assertEquals(EsAction.INDEX_WRITE, putMapping.action());
        assertTrue(putMapping.action().isWriteOperation());

        EsRequestInfo createIndex = EsRequestParser.parse(HttpMethod.PUT, "/orders");
        assertEquals(EsAction.INDEX_WRITE, createIndex.action());

        EsRequestInfo getIndex = EsRequestParser.parse(HttpMethod.GET, "/orders");
        assertEquals(EsAction.INDEX_READ, getIndex.action());

        EsRequestInfo deleteWildcard = EsRequestParser.parse(HttpMethod.DELETE, "/*");
        assertEquals(EsAction.INDEX_WRITE, deleteWildcard.action());
        assertTrue(deleteWildcard.wildcardIndex());

        EsRequestInfo deleteAll = EsRequestParser.parse(HttpMethod.DELETE, "/_all");
        assertEquals(EsAction.INDEX_WRITE, deleteAll.action());
        assertTrue(deleteAll.wildcardIndex());
    }

    @Test
    void shouldSupportEs6LegacyTypedRoutes() {
        EsRequestInfo es6Search = EsRequestParser.parse(HttpMethod.POST, "/orders/order/_search");
        assertEquals(EsAction.SEARCH, es6Search.action());
        assertEquals(List.of("orders"), es6Search.indices());
        assertEquals("_search", es6Search.endpoint());

        EsRequestInfo es6Bulk = EsRequestParser.parse(HttpMethod.POST, "/orders/order/_bulk");
        assertEquals(EsAction.BULK, es6Bulk.action());

        EsRequestInfo es6AutoIdWrite = EsRequestParser.parse(HttpMethod.POST, "/orders/order");
        assertEquals(EsAction.INDEX_DOC, es6AutoIdWrite.action());

        EsRequestInfo es6PutDoc = EsRequestParser.parse(HttpMethod.PUT, "/orders/order/1001");
        assertEquals(EsAction.INDEX_DOC, es6PutDoc.action());

        EsRequestInfo es6GetDoc = EsRequestParser.parse(HttpMethod.GET, "/orders/order/1001");
        assertEquals(EsAction.GET_DOC, es6GetDoc.action());

        EsRequestInfo es6DeleteDoc = EsRequestParser.parse(HttpMethod.DELETE, "/orders/order/1001");
        assertEquals(EsAction.DELETE_DOC, es6DeleteDoc.action());

        EsRequestInfo es6UpdateDoc = EsRequestParser.parse(HttpMethod.POST, "/orders/order/1001/_update");
        assertEquals(EsAction.INDEX_DOC, es6UpdateDoc.action());

        EsRequestInfo es6Source = EsRequestParser.parse(HttpMethod.GET, "/orders/order/1001/_source");
        assertEquals(EsAction.GET_DOC, es6Source.action());
    }

    @Test
    void shouldSupportEs7AndEs8Routes() {
        EsRequestInfo knn = EsRequestParser.parse(HttpMethod.POST, "/vectors/_knn_search");
        assertEquals(EsAction.SEARCH, knn.action());

        EsRequestInfo pit = EsRequestParser.parse(HttpMethod.POST, "/orders/_pit?keep_alive=1m");
        assertEquals(EsAction.SEARCH, pit.action());

        EsRequestInfo putDoc = EsRequestParser.parse(HttpMethod.PUT, "/orders/_doc/123");
        assertEquals(EsAction.INDEX_DOC, putDoc.action());

        EsRequestInfo getDoc = EsRequestParser.parse(HttpMethod.GET, "/orders/_doc/123");
        assertEquals(EsAction.GET_DOC, getDoc.action());

        EsRequestInfo deleteByQuery = EsRequestParser.parse(HttpMethod.POST, "/orders/_delete_by_query");
        assertEquals(EsAction.DELETE_DOC, deleteByQuery.action());

        EsRequestInfo multiIndex = EsRequestParser.parse(HttpMethod.GET, "/orders-01,orders-02/_search");
        assertEquals(EsAction.SEARCH, multiIndex.action());
        assertEquals(List.of("orders-01", "orders-02"), multiIndex.indices());
        assertFalse(multiIndex.wildcardIndex());
    }

    @Test
    void shouldSupportXPackEndpointsAcrossVersions() {
        EsRequestInfo es6XpackSql = EsRequestParser.parse(HttpMethod.POST, "/_xpack/sql?format=json");
        assertEquals(EsAction.SEARCH, es6XpackSql.action());

        EsRequestInfo es6XpackSecurity = EsRequestParser.parse(HttpMethod.PUT, "/_xpack/security/user/admin");
        assertEquals(EsAction.CLUSTER_WRITE, es6XpackSecurity.action());

        EsRequestInfo es6XpackMonitorBulk = EsRequestParser.parse(HttpMethod.POST, "/_xpack/monitoring/_bulk");
        assertEquals(EsAction.BULK, es6XpackMonitorBulk.action());

        EsRequestInfo es8Esql = EsRequestParser.parse(HttpMethod.POST, "/_query");
        assertEquals(EsAction.SEARCH, es8Esql.action());

        EsRequestInfo ilmGet = EsRequestParser.parse(HttpMethod.GET, "/_ilm/policy/logs-policy");
        assertEquals(EsAction.CLUSTER_READ, ilmGet.action());

        EsRequestInfo watcherPut = EsRequestParser.parse(HttpMethod.PUT, "/_watcher/watch/cpu_alert");
        assertEquals(EsAction.CLUSTER_WRITE, watcherPut.action());

        EsRequestInfo ccrFollow = EsRequestParser.parse(HttpMethod.PUT, "/_ccr/auto_follow/pattern1");
        assertEquals(EsAction.CLUSTER_WRITE, ccrFollow.action());
    }
}

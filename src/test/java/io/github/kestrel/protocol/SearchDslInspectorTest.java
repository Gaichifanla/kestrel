package io.github.kestrel.protocol;

import io.github.kestrel.config.ProxyConfig;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SearchDslInspectorTest {

    private final ProxyConfig.GuardConfig cfg = new ProxyConfig.GuardConfig();

    @Test
    void shouldAllowSafeSearchDsl() {
        String dsl = """
                {
                  "from": 0,
                  "size": 50,
                  "query": {
                    "bool": {
                      "must": [
                        {"term": {"status": "PAID"}},
                        {"wildcard": {"order_no": "JT2026*"}}
                      ]
                    }
                  }
                }
                """;
        ByteBuf buf = Unpooled.copiedBuffer(dsl, StandardCharsets.UTF_8);
        int readerBefore = buf.readerIndex();

        Optional<String> result = SearchDslInspector.inspect(buf, cfg);
        assertTrue(result.isEmpty());
        assertEquals(readerBefore, buf.readerIndex());
        buf.release();
    }

    @Test
    void shouldBlockDeepPagination() {
        String dsl = "{\"from\": 9950, \"size\": 100, \"query\": {\"match_all\": {}}}";
        ByteBuf buf = Unpooled.copiedBuffer(dsl, StandardCharsets.UTF_8);

        Optional<String> result = SearchDslInspector.inspect(buf, cfg);
        assertTrue(result.isPresent());
        assertTrue(result.get().contains("Deep pagination"));
        buf.release();
    }

    @Test
    void shouldBlockOversizedSize() {
        String dsl = "{\"size\": 5000, \"query\": {\"match_all\": {}}}";
        ByteBuf buf = Unpooled.copiedBuffer(dsl, StandardCharsets.UTF_8);

        Optional<String> result = SearchDslInspector.inspect(buf, cfg);
        assertTrue(result.isPresent());
        assertTrue(result.get().contains("'size'"));
        buf.release();
    }

    @Test
    void shouldBlockLeadingWildcardShorthandAndObjectForm() {
        String shorthand = "{\"query\": {\"wildcard\": {\"user\": \"*admin\"}}}";
        ByteBuf buf1 = Unpooled.copiedBuffer(shorthand, StandardCharsets.UTF_8);
        Optional<String> res1 = SearchDslInspector.inspect(buf1, cfg);
        assertTrue(res1.isPresent());
        assertTrue(res1.get().contains("Leading wildcard"));
        buf1.release();

        String objectForm = "{\"query\": {\"wildcard\": {\"user\": {\"value\": \"?root\", \"case_insensitive\": true}}}}";
        ByteBuf buf2 = Unpooled.copiedBuffer(objectForm, StandardCharsets.UTF_8);
        Optional<String> res2 = SearchDslInspector.inspect(buf2, cfg);
        assertTrue(res2.isPresent());
        assertTrue(res2.get().contains("Leading wildcard"));
        buf2.release();
    }

    @Test
    void shouldBlockNumericOverflowInSizeAndFrom() {
        String hugeSize = "{\"size\": 99999999999999999999999, \"query\": {\"match_all\": {}}}";
        ByteBuf buf = Unpooled.copiedBuffer(hugeSize, StandardCharsets.UTF_8);
        Optional<String> res = SearchDslInspector.inspect(buf, cfg);
        assertTrue(res.isPresent());
        assertTrue(res.get().contains("'size'"));
        buf.release();
    }
}

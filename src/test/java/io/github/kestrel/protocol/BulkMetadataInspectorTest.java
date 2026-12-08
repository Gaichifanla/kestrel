package io.github.kestrel.protocol;

import io.github.kestrel.core.auth.AccountPrincipal;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BulkMetadataInspectorTest {

    private final AccountPrincipal orderWriter = new AccountPrincipal("order-writer", "order-es", List.of("orders-*"), true, false);

    @Test
    void shouldAllowAuthorizedMixedBulkActionsAndSkipPayloadLines() {
        String ndjson = """
                {"index":{"_index":"orders-2026","_id":"1"}}
                {"field":"value_with_fake_index","nested":{"_index":"secret-index"}}
                {"delete":{"_index":"orders-2026","_id":"2"}}
                {"update":{"_index":"orders-2027","_id":"3"}}
                {"doc":{"status":"PAID"}}
                """;
        ByteBuf buf = Unpooled.copiedBuffer(ndjson, StandardCharsets.UTF_8);
        int readerBefore = buf.readerIndex();

        Optional<String> result = BulkMetadataInspector.inspect(buf, orderWriter, null);
        assertTrue(result.isEmpty());
        assertEquals(readerBefore, buf.readerIndex());
        buf.release();
    }

    @Test
    void shouldBlockUnauthorizedIndexHiddenInBulkPayload() {
        String ndjson = """
                {"index":{"_index":"orders-2026","_id":"1"}}
                {"id":1}
                {"index":{"_index":"finance-secret","_id":"2"}}
                {"amount":999}
                """;
        ByteBuf buf = Unpooled.copiedBuffer(ndjson, StandardCharsets.UTF_8);

        Optional<String> result = BulkMetadataInspector.inspect(buf, orderWriter, null);
        assertTrue(result.isPresent());
        assertTrue(result.get().contains("finance-secret"));
        buf.release();
    }

    @Test
    void shouldUseDefaultIndexWhenActionOmitsIndexAndStillCatchOverride() {
        String okWithDefault = """
                {"index":{"_id":"1"}}
                {"id":1}
                """;
        ByteBuf buf1 = Unpooled.copiedBuffer(okWithDefault, StandardCharsets.UTF_8);
        assertTrue(BulkMetadataInspector.inspect(buf1, orderWriter, "orders-2026").isEmpty());
        buf1.release();

        String sneakyOverride = """
                {"index":{"_id":"1"}}
                {"id":1}
                {"delete":{"_index":"logs-2026","_id":"99"}}
                """;
        ByteBuf buf2 = Unpooled.copiedBuffer(sneakyOverride, StandardCharsets.UTF_8);
        Optional<String> res2 = BulkMetadataInspector.inspect(buf2, orderWriter, "orders-2026");
        assertTrue(res2.isPresent());
        assertTrue(res2.get().contains("logs-2026"));
        buf2.release();
    }
}

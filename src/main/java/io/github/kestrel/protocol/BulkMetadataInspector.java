package io.github.kestrel.protocol;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import io.github.kestrel.core.auth.AccountPrincipal;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;

import java.io.IOException;
import java.io.InputStream;
import java.util.Optional;

/**
 * Lightweight NDJSON line scanner for Elasticsearch _bulk requests.
 * Parses ONLY action/metadata lines to extract action type and "_index" for authorization,
 * completely skipping document payload lines without JSON parsing or String allocation.
 */
public final class BulkMetadataInspector {

    private static final JsonFactory JSON_FACTORY = new JsonFactory();

    private record BulkActionMeta(String action, String index) {
    }

    private BulkMetadataInspector() {
    }

    public static Optional<String> inspect(ByteBuf body, AccountPrincipal principal, String defaultIndex) {
        return inspect(body, null, principal, defaultIndex, 20 * 1024 * 1024);
    }

    /**
     * Scans a _bulk ByteBuf without altering its readerIndex.
     * Supports gzip-encoded bulk payloads while keeping identity payloads zero-copy and zero-allocation on data lines.
     *
     * @param body                 raw NDJSON bulk payload
     * @param contentEncoding      optional Content-Encoding header value
     * @param principal            authenticated account principal
     * @param defaultIndex         fallback index from URI (e.g. "orders" for /orders/_bulk), or null for global /_bulk
     * @param maxDecompressedBytes cap for decompressed gzip payloads to defend against gzip bombs
     * @return Optional violation reason if unauthorized, or empty if all bulk items are allowed
     */
    public static Optional<String> inspect(ByteBuf body, String contentEncoding, AccountPrincipal principal, String defaultIndex, int maxDecompressedBytes) {
        if (body == null || !body.isReadable() || principal == null) {
            return Optional.empty();
        }
        ByteBuf scanBuf;
        try {
            scanBuf = BodyStreamDecoder.decodeToByteBuf(body, contentEncoding, maxDecompressedBytes);
        } catch (BodyStreamDecoder.UnsupportedContentEncodingException | BodyStreamDecoder.DecompressedLimitExceededException e) {
            return Optional.of(e.getMessage());
        } catch (IOException e) {
            return Optional.of("Malformed compressed _bulk payload: " + e.getMessage());
        }

        int pos = scanBuf.readerIndex();
        int end = scanBuf.writerIndex();

        while (pos < end) {
            int lineEnd = findLineEnd(scanBuf, pos, end);
            int trimmedEnd = trimTrailingCr(scanBuf, pos, lineEnd);

            if (trimmedEnd > pos) {
                BulkActionMeta meta = parseActionLine(scanBuf, pos, trimmedEnd - pos);
                if (meta != null) {
                    String targetIndex = (meta.index() != null && !meta.index().isEmpty()) ? meta.index() : defaultIndex;
                    if (targetIndex == null || targetIndex.isEmpty()) {
                        return Optional.of("Bulk action '" + meta.action() + "' is missing target '_index'");
                    }
                    if (!principal.canAccessIndex(targetIndex)) {
                        return Optional.of("Account '" + principal.username() + "' has no permission on bulk target index '" + targetIndex + "'");
                    }
                    if ("delete".equals(meta.action()) && !principal.canPerform(RestAction.DELETE_DOC)) {
                        return Optional.of("Account '" + principal.username() + "' is not allowed to perform bulk delete");
                    }

                    pos = nextLineStart(lineEnd, end);

                    if (!"delete".equals(meta.action()) && pos < end) {
                        int payloadLineEnd = findLineEnd(scanBuf, pos, end);
                        pos = nextLineStart(payloadLineEnd, end);
                    }
                    continue;
                }
            }

            pos = nextLineStart(lineEnd, end);
        }

        return Optional.empty();
    }

    private static BulkActionMeta parseActionLine(ByteBuf buf, int offset, int length) {
        InputStream in = new ByteBufInputStream(buf.slice(offset, length));
        try (JsonParser parser = JSON_FACTORY.createParser(in)) {
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return null;
            }
            if (parser.nextToken() != JsonToken.FIELD_NAME) {
                return null;
            }
            String action = parser.currentName();
            if (parser.nextToken() != JsonToken.START_OBJECT) {
                return new BulkActionMeta(action, null);
            }

            String index = null;
            while (parser.nextToken() != JsonToken.END_OBJECT && parser.currentToken() != null) {
                if (parser.currentToken() == JsonToken.FIELD_NAME) {
                    String field = parser.currentName();
                    JsonToken valToken = parser.nextToken();
                    if ("_index".equals(field) && valToken == JsonToken.VALUE_STRING) {
                        index = parser.getText();
                        break;
                    }
                }
            }
            return new BulkActionMeta(action, index);
        } catch (IOException e) {
            return null;
        }
    }

    private static int findLineEnd(ByteBuf buf, int from, int end) {
        int nl = buf.indexOf(from, end, (byte) '\n');
        return nl >= 0 ? nl : end;
    }

    private static int trimTrailingCr(ByteBuf buf, int start, int lineEnd) {
        if (lineEnd > start && buf.getByte(lineEnd - 1) == '\r') {
            return lineEnd - 1;
        }
        return lineEnd;
    }

    private static int nextLineStart(int lineEnd, int end) {
        return lineEnd < end ? lineEnd + 1 : end;
    }
}

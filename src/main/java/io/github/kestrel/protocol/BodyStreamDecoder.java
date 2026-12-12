package io.github.kestrel.protocol;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufInputStream;
import io.netty.buffer.Unpooled;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.zip.GZIPInputStream;

/**
 * Decodes Content-Encoding (identity / gzip) for on-demand body inspection with decompression size guards
 * to prevent gzip bomb memory exhaustion while leaving the original ByteBuf untouched.
 */
public final class BodyStreamDecoder {

    public static final class UnsupportedContentEncodingException extends IOException {
        public UnsupportedContentEncodingException(String encoding) {
            super("Unsupported Content-Encoding for body inspection: " + encoding);
        }
    }

    public static final class DecompressedLimitExceededException extends IOException {
        public DecompressedLimitExceededException(int maxBytes) {
            super("Decompressed request body exceeds inspection limit (" + maxBytes + " bytes)");
        }
    }

    private BodyStreamDecoder() {
    }

    public static boolean isGzip(String contentEncoding) {
        if (contentEncoding == null || contentEncoding.isBlank()) {
            return false;
        }
        String normalized = contentEncoding.trim();
        return "gzip".equalsIgnoreCase(normalized) || "x-gzip".equalsIgnoreCase(normalized);
    }

    public static boolean isIdentity(String contentEncoding) {
        return contentEncoding == null || contentEncoding.isBlank() || "identity".equalsIgnoreCase(contentEncoding.trim());
    }

    public static InputStream openStream(ByteBuf body, String contentEncoding, int maxDecompressedBytes) throws IOException {
        if (isIdentity(contentEncoding)) {
            return new ByteBufInputStream(body.duplicate());
        }
        if (isGzip(contentEncoding)) {
            return new BoundedInputStream(new GZIPInputStream(new ByteBufInputStream(body.duplicate())), maxDecompressedBytes);
        }
        throw new UnsupportedContentEncodingException(contentEncoding);
    }

    public static ByteBuf decodeToByteBuf(ByteBuf body, String contentEncoding, int maxDecompressedBytes) throws IOException {
        if (isIdentity(contentEncoding)) {
            return body.duplicate();
        }
        if (!isGzip(contentEncoding)) {
            throw new UnsupportedContentEncodingException(contentEncoding);
        }
        try (InputStream gzipIn = openStream(body, contentEncoding, maxDecompressedBytes);
             ByteArrayOutputStream out = new ByteArrayOutputStream(Math.min(Math.max(body.readableBytes() * 3, 256), maxDecompressedBytes))) {
            byte[] buf = new byte[4096];
            int n;
            while ((n = gzipIn.read(buf)) >= 0) {
                out.write(buf, 0, n);
            }
            return Unpooled.wrappedBuffer(out.toByteArray());
        }
    }

    private static final class BoundedInputStream extends InputStream {
        private final InputStream delegate;
        private final int maxBytes;
        private int totalRead;

        BoundedInputStream(InputStream delegate, int maxBytes) {
            this.delegate = delegate;
            this.maxBytes = maxBytes;
        }

        @Override
        public int read() throws IOException {
            int b = delegate.read();
            if (b >= 0) {
                checkLimit(1);
            }
            return b;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n = delegate.read(b, off, len);
            if (n > 0) {
                checkLimit(n);
            }
            return n;
        }

        private void checkLimit(int added) throws IOException {
            totalRead += added;
            if (maxBytes > 0 && totalRead > maxBytes) {
                throw new DecompressedLimitExceededException(maxBytes);
            }
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}

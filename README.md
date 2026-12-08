# Kestrel

**Kestrel** is a lightweight, high-performance Elasticsearch proxy built with **Java 21 + Netty** and a **Java SPI** microkernel architecture.

## Highlights

- **Zero-Thread-Hopping Proxy Core**: Frontend and backend channels share the exact same Netty `EventLoop` via per-(EventLoop, Node) `FixedChannelPool`.
- **Streaming & Backpressure**: Streams HTTP/Bulk payloads and responses chunk-by-chunk without full-body aggregation, protected by bidirectional `autoRead` backpressure.
- **Pluggable SPI Filter Chain**: Extensible `ProxyFilter` pipeline loaded via Java `ServiceLoader` for auth, routing, DSL guard, bulk inspection, and rate limiting.

## Roadmap

- **Phase 1**: Streaming HTTP reverse proxy kernel + same-EventLoop connection pool + SPI filter skeleton *(Done)*
- **Phase 2**: ES protocol parser, risky DSL guard, lightweight Bulk metadata inspector, multi-tenant routing & rate limiting
- **Phase 3**: Async slow-query audit, Prometheus metrics, backend health checks & benchmark report

# Kestrel

**Kestrel** is a lightweight, high-performance Elasticsearch proxy built with **Java 21 + Netty** and a **Java SPI** microkernel architecture (zero Spring overhead).

## Architecture

```text
Client (ES SDK / curl / Kibana)
  │  HTTP/1.1 Keep-Alive (Basic Auth)
  ▼
┌─────────────────────────────────────────────────────────────┐
│  Netty Frontend Server (HttpServerCodec + Streaming)        │
│    └─ Two-Tier Protocol Parsing:                            │
│       1) PathTrie Declarative Router (ES 6 / 7 / 8 + X-Pack)│
│       2) On-Demand Streaming Body Inspection (_search/_bulk)│
└─────────────────────────────┬───────────────────────────────┘
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  Pluggable Filter Chain (Built-in + Java SPI)               │
│    BasicAuthFilter  -> Multi-account auth & index ACL       │
│    ClusterRouteFilter -> Multi-cluster routing & cred swap  │
│    DslGuardFilter   -> Block wildcard DELETE & risky DSL    │
│    BulkGuardFilter  -> Per-item _bulk metadata index ACL    │
└─────────────────────────────┬───────────────────────────────┘
                              ▼
┌─────────────────────────────────────────────────────────────┐
│  Same-EventLoop Backend Pool (FixedChannelPool)             │
│    • Zero thread hopping between frontend & backend I/O     │
│    • Bidirectional autoRead backpressure (anti-OOM)         │
│    • Health-aware Round-Robin + auto ES version detection   │
└─────────────────────────────┬───────────────────────────────┘
                              ▼
                  Elasticsearch Clusters (6 / 7 / 8)
```

## Key Features

- **Zero-Thread-Hopping Proxy Core**: Frontend and backend channels share the exact same Netty `EventLoop` via per-`(EventLoop, Node)` `FixedChannelPool`.
- **Streaming & Backpressure**: Streams HTTP/Bulk payloads and responses chunk-by-chunk without global aggregation, guarded by bidirectional `autoRead` backpressure.
- **ES 6 / 7 / 8 + X-Pack Compatibility**: Lock-free `PathTrie` route classifier accurately separates read/write/admin actions across legacy typed ES 6 routes and modern ES 7/8/X-Pack endpoints.
- **HTTP Basic Auth & Credential Decoupling**: Multi-account index ACLs (`orders-*`) and read/write/admin permissions; transparently replaces or strips backend Elasticsearch credentials.
- **Zero-DOM DSL & Bulk Guards**:
  - `_search`: Streaming Jackson `JsonParser` blocks deep pagination (`from + size`), oversized `size`, and leading wildcard queries (`*abc` / `?abc`).
  - `_bulk`: Scans only NDJSON metadata lines to enforce per-item `_index` authorization, completely skipping document payload lines with zero JSON parsing.
- **Observability & High Availability**:
  - Async bounded-queue slow-query auditor (`SlowQueryAuditor`, never blocks Netty EventLoop).
  - Zero-dependency Prometheus metrics endpoint (`GET /_kestrel/metrics`) and cluster health/version endpoint (`GET /_kestrel/health`).
  - Periodic backend `GET /` health probes with automatic unhealthy node ejection, recovery, and ES version detection.

## Quick Start

1. Edit `src/main/resources/kestrel.yaml` (or pass `-Dconfig=/path/to/kestrel.yaml`).
2. Run `io.github.kestrel.KestrelApplication` with **JDK 21** (recommended JVM flag: `-XX:+UseZGC -XX:+ZGenerational`).
3. Verify endpoints:
   ```bash
   curl http://127.0.0.1:19200/_kestrel/health
   curl http://127.0.0.1:19200/_kestrel/metrics
   curl http://127.0.0.1:19200/_cluster/health
   ```

## Latency Benchmark

Run `io.github.kestrel.benchmark.ProxyLatencyBenchmark` directly from your IDE to measure direct backend vs. Kestrel proxy throughput and added P50/P95/P99 latency overhead on your hardware.

# NUMITRADE Service Level Objectives

These SLOs cover the critical control plane paths. Values are stated in wall-clock time from client request to response unless noted otherwise.

## Order latency
- p50: ≤ 8ms gateway-to-ack
- p95: ≤ 35ms gateway-to-ack
- p99: ≤ 75ms gateway-to-ack
- Measurement: timestamp at gateway ingress vs. matcher ack; reported via `order_latency_seconds` histogram.

## Market data freshness
- Max staleness: ≤ 250ms from source publish to gateway ingest.
- Alert threshold: > 500ms sustained for 30s.
- Measurement: `marketdata_staleness_seconds{source=...}` gauge/histogram and reconnect counters.

## Order reject error rate
- Budget: ≤ 0.2% of total order submissions over 5 minute windows.
- Hard fail: > 1% for any 1-minute window.
- Measurement: `orders_rejected_total{reason=...}` vs. `orders_submitted_total`.

## Notes
- SLOs are enforced via metrics scraped by Prometheus-compatible tooling and checked in CI load smoke.
- Violations must trigger paging in production and block releases until understood.

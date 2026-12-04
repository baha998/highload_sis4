# SIS #4 — Scale-out and Resilience

The Product Catalog was tested on a single-node Docker Desktop Kubernetes cluster with 50,000 products in PostgreSQL and Elasticsearch. The peak stage offered 2,300 reads/s and completed 2,261.33 reads/s at p99 378.14 ms. This run establishes a measured local load point above the 80 ms latency goal. [Run summary](../benchmarks/results/sis4/k8s-step4/summary.md) · [Machine and fixture](../benchmarks/results/sis4/k8s-step4/environment.json)

## Architecture

- **Read path.** Product cards use Redis cache-aside with TTL and post-commit, version-aware invalidation. Per-product `singleflight` shares concurrent cache-miss loads within each API pod. Fresh reads go straight to the PostgreSQL primary.
- **Resilience.** A configurable per-pod token bucket returns HTTP 429 with `Retry-After`. Separate search and write bulkheads return HTTP 503 when full. An open Redis breaker sends card reads to PostgreSQL. An open Elasticsearch breaker fails search quickly while SQL-backed routes continue. Each breaker admits a half-open probe after its cooldown.
- **Write and search path.** PostgreSQL stores the product change and its outbox snapshot in one transaction. The relay claims rows with `SKIP LOCKED` and a lease, publishes to `product.events` with `product_id` as the key, and acknowledges the row after the Kafka broker confirms the write. The consumer indexes the snapshot using Elasticsearch external versioning and treats version conflicts as idempotent completion. After retries are exhausted or a payload is invalid, the consumer publishes it to `product.events.dlq`. It commits the offset after indexing, a version conflict, or confirmed DLQ publication. Delivery is at least once. The direct PostgreSQL-to-Elasticsearch poller remains the default SIS #3 Compose path.
- **Observability and deployment.** Prometheus records HTTP latency and outcomes, cache hits and shared loads, circuit transitions, bulkhead rejects, database pool acquisition, and Kafka lag and DLQ activity. Kubernetes deploys the API, relay, indexer, and backing services. Startup, readiness, and liveness probes support rollout and recovery. The API's CPU-based HPA scales it from one to four replicas at a 60% target.

See the [architecture](architecture.md) and [Kubernetes guide](k8s.md) for the component contracts and deployment details.

## Verified results

The tables use the [run summary](../benchmarks/results/sis4/k8s-step4/summary.md), [main evidence](../benchmarks/results/sis4/k8s-step4/evidence.json), and the [cache](../benchmarks/results/sis4/k8s-step4/cache-confirmation/evidence.json) and [limits](../benchmarks/results/sis4/k8s-step4/limits-confirmation/evidence.json) confirmation evidence. RPS counts completed operations. Latencies in the outage rows refer to the named measurement window.

### Cache A/B and stampede

| Run | RPS | p50 ms | p95 ms | p99 ms | HTTP errors | Redis hit ratio | SQL card queries |
|---|---:|---:|---:|---:|---:|---:|---:|
| Cache off, initial | 240.00 | 1.18 | 2.24 | 3.24 | 0% | — | 6,915 |
| Cache on, initial | 240.00 | 1.08 | 2.47 | 4.00 | 0% | 91.75% | 1,224 |
| Cache off, within-TTL confirmation | 240.06 | 1.10 | 1.69 | 2.51 | 0% | — | 3,434 |
| Cache on, within-TTL confirmation | 240.06 | 1.00 | 1.66 | 2.33 | 0% | 99.94% | 1 |
| Cold stampede, six waves of 128 VUs | 150.23 | 8.43 | 235.22 | 259.55 | 0% | 73.64% | 50 |

Both A/B pairs used the same card and SQL listing mix. The first cache-on run included TTL expiry and one breaker cycle. The within-TTL confirmation recorded zero Redis bypasses and reduced SQL card reads from 3,434 to one. In the cold stampede run, 447 of 768 requests received a shared loader result.

### Failure and isolation tests

| Run or window | Route | RPS | p50 ms | p95 ms | p99 ms | Outcome |
|---|---|---:|---:|---:|---:|---|
| Redis scale-down, 15–20 s | Reads | 240.00 | 1.13 | 2.04 | 50.96 | 0% HTTP errors |
| Redis breaker open, 20–25 s | Reads | 240.00 | 1.14 | 1.93 | 2.81 | 0% HTTP errors |
| Elasticsearch breaker open, 20–25 s | Search | 54.20 | 1.00 | 2.00 | 2.80 | 271 HTTP 503 responses |
| Elasticsearch outage, full run | Cards | 119.21 | 1.09 | 2.34 | 4.34 | 15,736 HTTP 200 responses |
| Rate limiter, settled rollout | Cards | 180.00 | 0.83 | 1.99 | 2.68 | 1,849 HTTP 429 responses |
| Search bulkhead, settled rollout | Search | 151.81 | 3.36 | 4.99 | 9.95 | 101 HTTP 503 responses |
| Search bulkhead, settled rollout | Cards | 28.25 | 1.12 | 2.14 | 3.01 | 0% HTTP errors |

| Evidence | Result |
|---|---|
| Redis circuit transitions | Closed → Open 1, Open → Half-Open 7, Half-Open → Open 5, Half-Open → Closed 2. The run began with the breaker open after the preceding stampede. |
| Elasticsearch circuit transitions | Closed → Open 1, Open → Half-Open 12, Half-Open → Open 11, Half-Open → Closed 1. |
| Kafka lag and DLQ | Deliberately pausing the consumer accumulated 128 records. Committed lag returned to zero on all six partitions after resumption. The final DLQ held seven records. Targeted outbox replay repaired the seven stale fixture versions. |
| Admission metrics | The limiter and bulkhead counters matched the 1,849 HTTP 429 responses and 101 HTTP 503 responses in the settled-rollout runs. |

### Kubernetes HPA

| Stage | Offered RPS | Completed RPS | p50 ms | p95 ms | p99 ms | HTTP errors | Ready API pods |
|---|---:|---:|---:|---:|---:|---:|---|
| Warm-up | 100 | 99.97 | 1.28 | 3.88 | 6.80 | 0% | 1 |
| Ramp | 100 → 2,300 | 1,193.70 | 2.58 | 136.82 | 178.99 | 0% | 1 → 2 → 4 |
| Peak | 2,300 | 2,261.33 | 11.38 | 189.51 | 378.14 | 0% | 4 |
| Cool-down | 2,300 → 100 | 1,200.30 | 1.03 | 64.32 | 230.64 | 0% | 4 |

Two replicas were Ready at the 49.83-second sample and four at 69.79 seconds. k6 completed 267,662 HTTP requests and dropped 3,337 scheduled iterations across the run. HTTP error rates use completed requests as the denominator. The highest-throughput ten-second window with p99 below 80 ms delivered 924.7 RPS at p99 18.07 ms. A sustained stepped test would locate the crossing more precisely. [HPA timeline](../benchmarks/results/sis4/k8s-step4/timeline.csv)

## Bottleneck Analysis

| Bottleneck | Steady-peak evidence |
|---|---|
| PostgreSQL connection acquisition | Mean `pgxpool` wait was **37.39 ms**, versus **5.99 ms** mean SQL execution. **47.5%** of successful acquisitions took longer than **5 ms**. |
| Uneven API traffic and pod CPU quota | The busiest pod handled **53.7%** of reads and used **497.39m** of its **500m** CPU limit. The node's sampled CPU reached **20%**. |

Connection acquisition was the largest measured wait on the database path. The traffic skew is consistent with HTTP keep-alive connections pinning requests to individual pods behind the connection-level LoadBalancer. The run measured per-pod request counts and CPU, so connection pinning remains a hypothesis. Redis breaker bypasses also sent work back to PostgreSQL during the same interval. [Steady-peak evidence](../benchmarks/results/sis4/k8s-step4/evidence.json)

1. **Test request distribution first.** Compare the existing Service with an Envoy or Ingress L7 proxy that balances upstream requests across Ready pods. Run a separate keep-alive rotation variant to test the pinning hypothesis. Hold the dataset, offered load, and ready replica count fixed. Compare each pod's read share, throttled periods, and client p99, and account for extra connection setup when rotating connections.
2. **Tune the database after measuring distribution.** If pool wait remains high and PostgreSQL has CPU and connection headroom, raise `DB_POOL_SIZE` in a small step. Budget connections across all HPA replicas, rollout surge, and the relay. Watch acquisition latency, query latency, and primary CPU together because adding concurrent queries can increase contention. Evaluate replica routing for stale-tolerant default reads and listings in a separate run. Keep writes and fresh reads on the primary and retain the replica lag guard.

## Reproduce

Use the [Kubernetes guide](k8s.md) to build, install Metrics Server, and deploy to a clean local cluster. Confirm the Docker Desktop context, namespace `catalog`, healthy HPA, and API at `http://localhost:8080`. Install Windows k6 v1.2.3 and put `k6.exe` on PATH. Use a disposable namespace because the chaos scenarios deliberately stop dependencies and update fixture products. Run from the repository root with a fresh results directory.

```powershell
$sis4K6 = (Get-Command k6.exe).Source
$run = 'benchmarks/results/sis4/my-run'
python -B benchmarks/scripts/sis4_seed.py --products 50000 --out $run
python -B benchmarks/scripts/sis4.py --out $run --k6 $sis4K6 --products 50000 --suite all
python -B benchmarks/scripts/sis4_report.py --out $run

python -B benchmarks/scripts/sis4.py --out "$run/cache-confirmation" --k6 $sis4K6 --suite cache --cache-warmup 8 --cache-seconds 18
python -B benchmarks/scripts/sis4_report.py --out "$run/cache-confirmation"
python -B benchmarks/scripts/sis4.py --out "$run/limits-confirmation" --k6 $sis4K6 --suite limits
python -B benchmarks/scripts/sis4_report.py --out "$run/limits-confirmation"

go test ./...
go vet ./...
```

The recorded run restored the default HPA and workload replicas, removed temporary API overrides, and verified an empty outbox and zero consumer lag. See the [original result directory](../benchmarks/results/sis4/k8s-step4/) and [final cluster snapshot](../benchmarks/results/sis4/k8s-step4/cluster-final.json).

# SIS #4 load and resilience experiments

## Fixture and reproducibility

The namespace started with no products, categories, or pending outbox rows. The existing `benchmarks/sql/seed.sql` created 50,000 products with IDs 1–50,000, 128 categories, and 100 brands. The relay and consumer indexed 515 seed events, then a fixture-only Elasticsearch bulk load completed the initial projection. The pre-test counts matched at 50,000 in PostgreSQL and Elasticsearch, with zero pending outbox rows. Fixture initialization was excluded from timed measurements.

The test used the Windows k6 v1.2.3 executable against the Docker Desktop LoadBalancer at `http://localhost:8080`. The machine had an Intel Core i5-10500H with six physical cores and twelve logical processors. Docker reported twelve CPUs and 8,257,286,144 bytes of memory. Kubernetes was v1.36.1 with containerd v2.3.1. See [environment.json](environment.json) and [dataset.json](dataset.json).

Run from the repository root against a healthy disposable `catalog` namespace. Select a new output directory under `benchmarks/results/sis4/` for every full run.

```powershell
$run = 'benchmarks/results/sis4/my-run'
python -B benchmarks/scripts/sis4_seed.py --products 50000 --out $run
python -B benchmarks/scripts/sis4.py --out $run --k6 $sis4K6 --products 50000 --suite all
python -B benchmarks/scripts/sis4_report.py --out $run
```

The two confirmation runs used the same k6 executable and fixture.

```powershell
python -B benchmarks/scripts/sis4.py --out "$run/cache-confirmation" --k6 $sis4K6 --suite cache --cache-warmup 8 --cache-seconds 18
python -B benchmarks/scripts/sis4_report.py --out "$run/cache-confirmation"
python -B benchmarks/scripts/sis4.py --out "$run/limits-confirmation" --k6 $sis4K6 --suite limits
python -B benchmarks/scripts/sis4_report.py --out "$run/limits-confirmation"
```

`sis4.js` drives the open arrival-rate workload, except for synchronized stampede waves. Each case stores raw k6 summary JSON, actual setup time, workload parameters, pod metrics, HPA state, cAdvisor counters, and PostgreSQL snapshots. The report script produces [k6-results.csv](k6-results.csv), [timeline.csv](timeline.csv), and [evidence.json](evidence.json). k6 latency is `Response.timings.duration`, which excludes connection setup and time blocked before sending. Rates are completed operations divided by the scheduled window. In the Elasticsearch case a write operation is the result of the version-read/PATCH workflow. The native `http_reqs` counter also includes the preliminary GETs for writes.

## Controls

- The cache and chaos tests hold the HPA at one replica. Cache A/B uses the same deterministic 80% product card and 20% PostgreSQL listing mix at 240 requests/s. The only request change is `fresh=true` on cards in A. Both cases get a warm-up. Redis hit ratio uses hits divided by hits plus misses, separately from breaker bypasses and Redis errors. A cache miss can generate a second lookup when the elected loader rechecks Redis.
- The stampede scenario uses 128 VUs and six synchronized waves, one cold key per wave. It records completed cards, shared singleflight followers, and measured SQL card queries. A shared follower receives an already-running loader result. Use the measured query count for database work, because a follower might otherwise have hit a freshly populated cache.
- The Redis experiment scales the dependency down and requests restoration 25 seconds later. The Elasticsearch experiment leaves the consumer active for the first part of the outage to test its default retry/DLQ policy, then pauses it to deliberately build a broker backlog. It resumes the consumer after Elasticsearch is ready. The post-resume checks compare committed offsets and Elasticsearch versions. Test-created versions that fell into the DLQ are selectively requeued when needed.
- Rate limiting and the search bulkhead use temporary Deployment environment overrides. The script removes those overrides and restores the backing services. It restores the HPA to one through four replicas at the configured 60% target before measuring scale-out.
- The HPA test runs 30 seconds of warm-up at 100 RPS, a 40-second ramp to 2,300 RPS, 80 seconds at the peak offer, and a 30-second ramp back to 100 RPS. Sampling targets 10-second intervals. The HPA can take longer to scale than these samples can resolve. Percentiles are reported per window. [k6 arrival-rate behavior](https://grafana.com/docs/k6/latest/using-k6/scenarios/executors/ramping-arrival-rate/) · [HPA CPU target and readiness behavior](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)

## Experiment 1 — cache and stampede

| Case | Completed operations | RPS | p50 ms | p95 ms | p99 ms | Errors | Redis hit ratio | SQL card queries |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Cache off, 36 s | 8,640 | 240.00 | 1.18 | 2.24 | 3.24 | 0% | — | 6,915 |
| Cache on, 36 s | 8,640 | 240.00 | 1.08 | 2.47 | 4.00 | 0% | 91.75% | 1,224 |
| Cold waves, 128 VUs | 768 | 150.23 | 8.43 | 235.22 | 259.55 | 0% | 73.64% | 50 |

The initial A/B pair reduced SQL card calls by 82.3%. The cache-on run included key expiry during measurement and one spontaneous Redis breaker cycle, with 1,933 bypassed Redis lookup attempts. It reduced the median and database work, while overall p99 rose from 3.24 to 4.00 ms. The stampede run measured 447 shared followers (58.2% of 768 requests), 50 SQL card queries and zero HTTP failures. That run also opened the Redis breaker once.

The matched confirmation used 8 seconds of warm-up and 18 seconds of measurement at the same arrival rate, within the 30-second minimum TTL.

| Confirmation | RPS | p50 ms | p95 ms | p99 ms | Errors | Redis hit ratio | SQL card queries | PostgreSQL CPU |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Cache off | 240.06 | 1.10 | 1.69 | 2.51 | 0% | — | 3,434 | 78.44m |
| Cache on | 240.06 | 1.00 | 1.66 | 2.33 | 0% | 99.94% | 1 | 44.54m |

The confirmation recorded 3,433 Redis hits, two misses including the loader recheck, zero Redis errors, and zero breaker bypasses. Overall p99 fell by 7.2%. PostgreSQL CPU samples fell by about 43%. [Confirmation summaries and snapshots](cache-confirmation/)

## Experiment 2 — failures and isolation

| Case or window | Route | RPS | p50 ms | p95 ms | p99 ms | Non-200 |
|---|---|---:|---:|---:|---:|---:|
| Redis outage, 15–20 s transition window | All reads | 240.00 | 1.13 | 2.04 | 50.96 | 0% |
| Redis outage, 20–25 s open window | All reads | 240.00 | 1.14 | 1.93 | 2.81 | 0% |
| Elasticsearch outage, 20–25 s open window | Search | 54.20 | 1.00 | 2.00 | 2.80 | 100% (271 × 503) |
| Elasticsearch outage, full run | Cards | 119.21 | 1.09 | 2.34 | 4.34 | 0% (15,736 × 200) |
| Rate limit, final settled 8–12 s window | Cards | 180.00 | 0.81 | 1.56 | 2.24 | 86.11% (620 × 429) |
| Search bulkhead, full run | Search | 151.81 | 3.82 | 9.80 | 40.26 | 8.60% (209 × 503) |
| Search bulkhead, full run | Cards | 28.25 | 1.06 | 2.83 | 3.56 | 0% |

Redis served 17,281 reads without an HTTP error across the full run. The breaker was open immediately after scale-down, reached half-open during probes, and was sampled closed about 50 seconds into the run, roughly 10 seconds after the restore command. The Redis counter deltas show 1 closed-to-open, 7 open-to-half-open, 5 half-open-to-open, and 2 half-open-to-closed transitions. The run started with the breaker open from the preceding cold wave experiment.

Elasticsearch returned 3,131 search 503s out of 6,703 searches. Its breaker recorded one opening, 12 half-open probes, 11 probe failures, and one successful close. Search p99 reached 735.49 ms over the entire disruption and recovery, which includes startup and catch-up. The already-open steady outage window returned search 503s with p99 2.80 ms. All 264 write operations returned 200. The active consumer recorded six DLQ messages before the pause snapshot. Pausing it deliberately accumulated 128 Kafka records across six partitions. After resuming against a ready Elasticsearch node, all six committed-offset lags reached zero. Seven fixture versions still differed from PostgreSQL at that point. A targeted outbox replay repaired all seven and the final lag returned to zero. [Pause offsets](es-outage/offsets-while-paused.txt) · [Resume offsets](es-outage/offsets-after-resume.txt) · [Projection reconciliation](es-outage/projection-after-replay.json)

The rate limiter's Prometheus counter matched all 1,409 HTTP 429s in the first run. The initial windows overlapped the previous pod's termination. The final four-second window admitted 100 requests at exactly 25 RPS and rejected the other 620. The bulkhead counter matched all 209 search rejections. The reproducible runner now waits for the old pod to exit before starting these tests.

| Settled-rollout confirmation | RPS | p50 ms | p95 ms | p99 ms | Non-200 |
|---|---:|---:|---:|---:|---:|
| Rate-limited card requests | 180.00 | 0.83 | 1.99 | 2.68 | 85.60% (1,849 × 429) |
| Bulkhead search requests | 151.81 | 3.36 | 4.99 | 9.95 | 4.16% (101 × 503) |
| Bulkhead card requests | 28.25 | 1.12 | 2.14 | 3.01 | 0% |

The Prometheus counters again matched both totals, and the token bucket admitted 311 of 2,160 card attempts across 12 seconds with a burst capacity of 12. The final DLQ partition offsets confirmed seven messages. [Limit confirmation summaries and snapshots](limits-confirmation/) · [Final cluster verification](cluster-final.json)

## Experiment 3 — HPA

| Stage | Offered RPS | Completed RPS | p50 ms | p95 ms | p99 ms | Non-200 | Ready API pods |
|---|---:|---:|---:|---:|---:|---:|---|
| Warm-up | 100 | 99.97 | 1.28 | 3.88 | 6.80 | 0% | 1 |
| Ramp | 100 → 2,300 | 1,193.70 | 2.58 | 136.82 | 178.99 | 0% | 1 → 2 → 4 |
| Peak | 2,300 | 2,261.33 | 11.38 | 189.51 | 378.14 | 0% | 4 |
| Cool-down | 2,300 → 100 | 1,200.30 | 1.03 | 64.32 | 230.64 | 0% | 4 |

The timeline observed one Ready pod through 39.79 seconds, two at 49.83 seconds, and four at 69.79 seconds. The four-pod count persisted through the 180-second test. k6 completed 267,662 HTTP requests and skipped 3,337 arrival iterations across the full run. The HTTP error denominator includes completed requests. Dropped iterations count work the injector could not start within the schedule, so the run's 0% HTTP error rate alone does not establish availability.

The highest observed ten-second window with p99 below the 80 ms goal delivered 924.7 RPS at p99 18.07 ms during the ramp. The 2,261.33 RPS peak sustained for 80 seconds exceeded the latency goal. These are the measured points for this workload and topology. A finer sustained-capacity sweep would be needed to locate the exact 80 ms crossing.

## Experiment 4 — bottleneck

**Traffic was uneven across the API pods and the busiest pod hit its 500m CPU limit. PostgreSQL connection acquisition was the largest measured database wait during the peak.**

In the four-pod interval from 79.84 to 149.84 seconds, the busiest API pod served 84,942 of 158,168 API reads (53.7%) and consumed 497.39m CPU. The other three pods consumed 168.97m, 214.29m, and 306.92m. Across API pods, 26.37% of cgroup quota periods were throttled. The node's Metrics API samples reached at most 20% CPU during the load test.

In the same interval, pgxpool acquisition averaged 37.39 ms and 42,193 of 88,804 successful acquisitions (47.5%) took longer than 5 ms. The PostgreSQL query histogram averaged 5.99 ms. PostgreSQL itself averaged 516.39m CPU against its 1,000m limit and was throttled in 9.79% of quota periods. These measurements show long pool waits alongside API throttling, with capacity still available on the node. Redis breaker bypasses reached 125,460 lookup attempts in this interval, increasing demand on PostgreSQL. The evidence captures concurrent effects. A separate intervention would be needed to isolate the impact of the CPU quota, request distribution, and cache timeouts. [Steady-peak evidence](evidence.json) · [Node and injector samples](node-hpa.jsonl)

## Final verification

All seven deployments returned to one Ready replica. The experiment removed all temporary API overrides and restored the HPA to one through four replicas at 60% CPU. PostgreSQL and Elasticsearch each contained 50,000 products, the outbox had zero pending rows, and the Prometheus consumer lag gauge was zero on all six partitions. The final readiness endpoint returned HTTP 200. [Cluster verification](cluster-final.json) · [Go test output](go-test.log)

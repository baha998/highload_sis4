# Course mapping

Slide numbers refer to the PDF page, counting the title as slide 1. All ten supplied decks were reviewed. Lectures 6 and 7 determine the tuning and correctness work for SIS #3.

| Lecture and slides | Concept | Catalog implementation and evidence |
|---|---|---|
| 1, 8, 10, 16–20, 27, 41 | Assignment criteria, AI disclosure, tails and read/write asymmetry | The [SIS #3 report](REPORT.md) and [SIS #4 report](SIS4-REPORT.md) link reproducible runs with measured percentiles and environment details. The README records AI use. |
| 2, 8–13, 36 | Cold TCP setup and connection costs | Experiment F measures opening a connection per operation against warm pools. The [SIS #4 bottleneck analysis](SIS4-REPORT.md#bottleneck-analysis) proposes a controlled keep-alive comparison to explain measured API traffic skew. |
| 3, 25, 27–34 | API versioning, deadlines and safe retries | Use /v1, propagate context, and retry outbox delivery with capped backoff and jitter. Test duplicate and out-of-order delivery. |
| 4, 17–20, 27–29, 35 | Bounded concurrency, overload and profiling | SIS #4 adds a token bucket, API concurrency limits, and a CPU-based HPA. HTTP tests cover overload and continued card access. The Kubernetes guide distinguishes API CPU pressure from shared PostgreSQL contention. |
| 5, 7–8, 13–16, 18–20 | Cache-aside, stale repopulation and cache loss | Redis cache-aside uses TTL and a version fence. SIS #4 adds per-product miss coalescing and a Redis circuit breaker. The [Kubernetes experiments](../benchmarks/results/sis4/k8s-step4/summary.md) compare matched cache paths, cold bursts, and fallback during a Redis outage. |
| **6, 6–10** | **B-trees, leftmost prefix, covering and partial indexes, scan nodes** | **A–C compare constraint-only, optimized and excessive indexes. Capture raw plans and inspect buffers, estimates, heap fetches and sorts.** |
| **6, 11, 21–22** | **N+1 and evidence** | **Category tree is one query and product listing uses a bounded number. Record query calls with pg_stat_statements. Supply before/after plans, p99 and write costs in REPORT.md.** |
| **6, 13–15, 17–20** | **Lost updates, MVCC, VACUUM, short transactions and lock contention** | **Replace JPA @Version with a SQL version predicate; test concurrent PATCH and atomic outbox writes. E measures MVCC cleanup, lock impact and dead tuples. H uses SKIP LOCKED and releases the transaction before Elasticsearch.** |
| **7, 6–11, 22–23** | **WAL replay, async durability, lag, routing and failover budgets** | **Use two pgxpool pools in place of Spring/HikariCP routing. G pauses replay, observes stale results, checks primary freshness and measures catch-up. Record observed lag and define failover scope separately.** |
| **7, 13–14, 22–23** | **Local partitioning, pruning, retention and partition-compatible keys** | **D/E compare ordinary, daily and weekly outbox tables. Demonstrate range pruning and guarded removal with equivalent eligible rows.** |
| **7, 19–23** | **Connection cost, pool sizing, transaction pooling** | **Experiment F uses pgxpool and PgBouncer. Try 10/20/40/80, or 5/20/100 for the lecture practice comparison. Report p99, server backends, queueing and resource use.** |
| 8, 8–10, 13, 17 | Consistency and workload-first storage | Use PostgreSQL as truth and Elasticsearch as an asynchronous projection. Verify stale reads with explicit read routing. |
| 9, 13–20, 22 | Atomic event publication, at-least-once and idempotency | Product and event share a PostgreSQL transaction. SIS #3 keeps its direct poller. SIS #4 adds a leased Kafka relay, product-keyed snapshots, versioned consumer indexing, and a DLQ before committing failed records. |
| 10, 7, 10, 16–17, 22 | Duration measurement, timeouts and stale lease holders | Use Go duration measurements, bounded calls, and claim tokens for acknowledgement. Test lease expiry and late acknowledgements. |

The Lecture 6 practice uses a ten-million-order example and asks for at most three indexes across the five queries. The optimized catalog configuration uses three product indexes for its own access patterns plus a partial outbox index for a separate workload. Lecture 7 uses monthly order partitions. The catalog compares daily and weekly UTC outbox partitions against a regular table. Week 1 slide 10 permits AI for project work and reserves assessed oral defenses for the student.

The [Phase 1 audit and measurements](../benchmarks/results/phase-1/summary.md) provide the recorded index evidence for Lecture 6 slides 6–11 and 21–22. The baseline pilot and matched rate report document CPU and scheduling effects in the sense discussed by Lecture 7 slides 3 and 19–22. The later scaling experiments remain separate.

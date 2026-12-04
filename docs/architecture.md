# Architecture

```mermaid
flowchart LR
  C[HTTP clients] --> API[Go catalog API]
  API --> R[(Redis cards)]
  API --> E[(Elasticsearch)]
  API -->|writes and fresh reads| P[(PostgreSQL primary)]
  API -->|eligible eventual reads| S[(Hot standby)]
  P -->|physical WAL| S
  P -->|leased outbox rows| W[Go indexer]
  W -->|external versions| E
  W -->|token-guarded ack or retry| P
  P -->|ordered leased rows| RY[Kafka relay]
  RY -->|keyed snapshots| K[(Kafka product events)]
  K --> KC[Kafka indexer group]
  KC -->|external versions| E
  KC -->|failed records| D[(Kafka DLQ)]
  API -. metrics .-> M[Prometheus]
  W -. metrics .-> M
  M --> G[Grafana]
```

`cmd/api` injects the service, PostgreSQL repository, and optional cache and search adapters into the standard-library HTTP handlers. Handlers validate transport concerns and map errors. The catalog service validates product fields and merges a PATCH against the current product. The repository executes the compare-and-set and outbox insert in the same database transaction. `cmd/indexer` only needs a write pool and Elasticsearch. The API uses bounded request and database deadlines, limits concurrent catalog traffic, and drains in-flight work on shutdown. The worker bounds claims and uses cancelable external calls. An interrupted claim can be recovered after lease expiry.

## Read routing and failure behavior

A fresh lookup bypasses Redis and the standby. Default lookups, category trees and listings tolerate replica lag. When configured, the API probes standby streaming and replay state once per second. It routes eventual reads to a healthy standby, falling back on probe or read failure if enabled. Replica misses can be legitimate stale answers. The probe uses replay age only while received WAL is behind. It cannot measure unsent WAL independently, and polling delays detection. The lab also records lag from the primary's WAL sender. A severely delayed replica may require a new base backup after retained WAL is gone.

PgBouncer is optional between the application and primary. Services use pgx extended execution without named prepared statements. Migrations connect directly. The lab uses role-level command timeouts because transaction pooling does not preserve per-client session state. A process restart or a replica outage remains an API availability concern if the primary lacks headroom to absorb fallback traffic.

[pgx execution modes and PgBouncer](https://pkg.go.dev/github.com/jackc/pgx/v5#hdr-PgBouncer)

An asynchronous standby can lose acknowledged data on primary failure. The repository doesn't automate promotion, failover, fencing or client discovery. Availability and recovery objectives require additional operational infrastructure and failure drills.

## Cache behavior

Lookup uses Redis cache-aside. A cache call has a 50 ms deadline, and errors fall through to PostgreSQL. Cached cards have a configurable TTL with per-product expiry spread. The two Redis keys for one product share a hash slot. After commit, an atomic Lua operation advances the version fence and removes superseded cards. A read fill refuses to overwrite a newer card or cross that fence. Padded version strings preserve integer comparisons in Lua.

On an ordinary card miss, a per-process `singleflight.Group` shares one load per product ID. The leader rechecks Redis before reading PostgreSQL and fills the cache once. The shared load has its own `REQUEST_TIMEOUT` deadline. Each caller stops waiting when its request is canceled, and the shared load can finish for remaining callers. Each API replica can still start its own load for the same product. Fresh reads bypass the cache and shared load.

Redis eviction or outage, failure between commit and invalidation, and standby lag longer than the fence lifetime can still produce stale ordinary reads. Writes can commit while the Redis breaker is open, so a skipped invalidation can leave an older card until its TTL expires. Use fresh routing when the caller needs the current version.

## API overload and dependency failures

| Setting | Default | Behavior |
|---|---:|---|
| `RATE_LIMIT_RPS` | 0 | Per-process token refill rate. Zero disables the token bucket. |
| `RATE_LIMIT_BURST` | 100 | Initial and maximum token capacity. Rejections return HTTP 429 with `Retry-After: 1`. |
| `MAX_IN_FLIGHT` | 512 | Global API concurrency budget. |
| `MAX_SEARCH_IN_FLIGHT` | 64 | Additional limit for Elasticsearch search routes. |
| `MAX_WRITE_IN_FLIGHT` | 8 | Additional limit shared by create and PATCH. |
| `CIRCUIT_BREAKER_FAILURE_THRESHOLD` | 5 | Consecutive dependency failures required to open each breaker. |
| `CIRCUIT_BREAKER_OPEN_TIMEOUT` | 5s | Cooldown before the next dependency operation can take the single half-open probe. |

Health, readiness, and metrics bypass the rate and concurrency limits. Search and writes take a route slot before taking a global slot. Exhausted pools return HTTP 503 without queuing. For lower global limits the route defaults shrink automatically. With a global limit of at least three, the combined route limits must leave a global slot for other routes. With limits of one or two, the global cap can still be filled by search and writes. The bulkheads isolate HTTP admission. Database work from different routes can still share the same PostgreSQL pool.

The API has independent breakers for Redis and Elasticsearch. Redis reads, fills, and invalidations skip Redis while its breaker is open. Card reads fall through to PostgreSQL. Search returns HTTP 503 immediately while its breaker is open. Each breaker allows one probe after its cooldown. Success closes it and failure starts a new cooldown. A Redis key miss counts as success. Caller cancellation and invalid search input do not count as dependency failures.

`catalog_cache_singleflight_shared_total` counts each caller that receives another caller's load result, excluding the loader and canceled waiters. This measures coalesced calls. Redis hit and miss counters include the leader's recheck, and the `bypass` outcome counts reads skipped by the breaker. Use database query metrics to verify the actual reduction in database calls. `catalog_http_rate_limited_total` counts HTTP 429 responses from the limiter. `catalog_bulkhead_rejected_total{pool}` counts rejects for `global`, `search`, and `write`. `catalog_circuit_breaker_state{dependency}` reports 0 for closed, 1 for open, and 2 for half-open. `catalog_circuit_breaker_transitions_total{dependency,from,to}` records transitions.

The cache load uses `singleflight` from the existing `golang.org/x/sync` module, now declared as a direct dependency. The rate limiter and circuit breaker use the Go standard library.

## Outbox behavior

Each event is a full immutable product snapshot. The worker claims pending events ordered by ID using a short `FOR UPDATE SKIP LOCKED` statement. Each claim generates a UUID and a lease expiry. Indexed and acknowledged events become processed. Failed attempts use capped exponential backoff with jitter. Lost leases are recoverable. A stale worker cannot acknowledge a replacement lease. The worker holds no database transaction during Elasticsearch I/O.

Elasticsearch strict external versions reject duplicate and older snapshots. The worker accepts the explicit version-conflict response as successful delivery. The resulting projection converges under reordering. Persistent bad events remain inspectable with attempts and last error. Outbox retention must keep every unprocessed event.

When Elasticsearch is disabled or unavailable, search returns a dependency error while PostgreSQL paths keep serving. Search orders on `price,id,_shard_doc`, uses `search_after` with a point in time, and releases the snapshot on the final page. Expiry handles abandoned cursors.

[Elasticsearch pagination reference](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results)

### Kafka delivery

`INDEXER_MODE=direct` remains the default and keeps the SIS #3 PostgreSQL-to-Elasticsearch poller. In the Kafka profile, `relay` publishes and `kafka-indexer` consumes. Run the relay and direct poller on separate outboxes. They claim from the same pending set and acknowledge different delivery milestones.

The relay uses the existing lease and token. Its claim also checks for any unprocessed lower version of the same product, including leased rows and rows in backoff. The existing unique product/version index supports this check. A backlog for one product delays that product's newer versions while other products remain eligible. Each message contains the event ID, product ID, version, outbox creation timestamp, and the full product snapshot. The decimal product ID is the Kafka key. The relay waits for synchronous `acks=all` before acknowledging the PostgreSQL row. A failed publish schedules an outbox retry. A crash after a broker acknowledgement and before the database acknowledgement can produce a duplicate. Keep the product topic's partition count stable while producing to preserve key placement.

The consumer commits a record's offset only after Elasticsearch accepts its snapshot or the DLQ acknowledges the failed record. An Elasticsearch version conflict counts as success because the index already holds that version or a newer one. Transient failures use exponential backoff with jitter, capped at two seconds per delay. Malformed messages and permanent snapshot errors go straight to the DLQ. After the retry budget is spent, the DLQ stores the original topic, partition, offset, key, original bytes as Base64, error, and failure timestamp. Use the three original coordinates to identify duplicate DLQ deliveries. If DLQ publication or the offset commit fails, the consumer exits so its supervisor can restart from the last committed offset. Each consumer processes one record at a time. More group members can process different partitions, up to the product topic's partition count.

The relay and consumer expose `/healthz`, `/readyz`, and `/metrics`. Relay readiness probes PostgreSQL and Kafka. Consumer readiness probes the Elasticsearch index and Kafka. On shutdown both stop taking work, finish the current bounded operation, and flush their producers. The consumer leaves the group after finalizing the current record's offset when delivery succeeded.

Kafka metrics use the `catalog_kafka_` prefix. The relay reports `publish_total{result}` and `publish_duration_seconds`. The consumer reports `consume_total{result}`, `dlq_total`, `end_to_end_lag_seconds` from the outbox timestamp to a successful Elasticsearch write, and `consumer_lag{group,topic,partition}` from committed offsets to partition log ends. The group-wide gauge is sampled every five seconds. When scraping multiple members, aggregate that gauge with `max` across instances.

[franz-go](https://github.com/twmb/franz-go) supplies the pure-Go producer, consumer group client, and `pkg/kadm` for broker-side group lag. The local Compose broker is single-node Apache Kafka in KRaft mode. Its topics have a replication factor of one, so an acknowledgement has no second broker copy. PostgreSQL, Kafka, and Elasticsearch are separate durability boundaries. Delivery is at least once.

| Setting | Default in Compose |
|---|---|
| `KAFKA_BROKERS` | `kafka:9092` |
| `KAFKA_TOPIC_PRODUCTS` | `product.events` (six partitions) |
| `KAFKA_TOPIC_DLQ` | `product.events.dlq` (three partitions) |
| `KAFKA_CONSUMER_GROUP` | `catalog-es-indexer` |
| `KAFKA_CONSUMER_MAX_RETRIES` | `3` retries after the first attempt, range 0–8 |
| `RELAY_METRICS_PORT`, `KAFKA_INDEXER_METRICS_PORT` | `19091`, `19092` on loopback |

## Search rebuild

For a new seeded stack use `seed --index-seed`. To repopulate from an existing catalog, run the bounded `catalogctl enqueue-backfill` operation on the primary. Use a fresh index name for a deliberate rebuild and coordinate switching the API and indexer with a refresh and backlog verification. The bundled stack uses one configured index name and has no alias-cutover automation.

```sh
docker compose run --rm migrate /app/catalogctl enqueue-backfill
```

A production deployment needs environment-specific secrets, network controls at ingress, backups, failover orchestration, and capacity measurements. The supplied topology provides a local engineering and measurement environment.

The [local Kubernetes deployment](k8s.md) scales the API independently of the relay, Kafka indexer, and backing services. The primary, broker, and search node each keep their own volume. The local topology is intended for scale-out measurements and rollout checks.

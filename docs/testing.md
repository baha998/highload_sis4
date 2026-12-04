# Testing

The default Go suite runs pure-Go unit and HTTP handler tests. The integration package creates uniquely named test databases from the configured PostgreSQL cluster and tears down those databases. Use the disposable Compose cluster with the expected privileges.

```sh
docker compose --profile replica --profile pooler up -d --build --wait api standby pgbouncer
export TEST_DATABASE_URL='postgres://catalog:catalog@127.0.0.1:55432/catalog?sslmode=disable'
export TEST_REPLICA_URL='postgres://catalog:catalog@127.0.0.1:55433/catalog?sslmode=disable'
export TEST_PGBOUNCER_URL='postgres://catalog:catalog@127.0.0.1:56432/catalog?sslmode=disable'
go test -count=1 -v ./tests/integration
go test -race -count=1 ./...
```

In PowerShell use `$env:TEST_DATABASE_URL = '...'` and the same form for the other two variables. The replica test pauses replay briefly and resumes it during cleanup. Run it in the catalog lab without other workloads. The PgBouncer test inserts unique fixture rows and deletes only those rows.

When search is enabled and the dataset is seeded, run the live HTTP verification.

```sh
python benchmarks/scripts/smoke.py --search
```

The smoke script creates disposable products with unique SKUs. It verifies product and version paging behavior through the live API. With search enabled it waits for the asynchronous event projection. Use the Go integration tests to verify database rollback and concurrent writes.

## API cache and resilience

Run `go test ./...` and `go test -race ./...`. The unit suite covers coalesced cache misses with a canceled caller, token-bucket burst and refill, concurrent search and write saturation, and Redis and Elasticsearch breaker recovery. These tests use controlled operations and Go's virtual test clock. They do not measure load-test latency or the effects of an outage on a live database.

The SIS #4 Step 1 checks passed on Windows with Go 1.26.11 and GCC. In addition to the unit suite and race detector, `go test -count=1 -v ./tests/integration` passed all seven tests against an isolated Docker Desktop Compose project with PostgreSQL 17, a streaming standby, and PgBouncer. `go test -race -count=1 ./...` also passed with those dependencies enabled. Redis and Elasticsearch failure behavior was checked with test doubles. No load or live search smoke test was run for this step.

## Kafka pipeline

Use a separate Compose project and volumes for this profile. Set `COMPOSE_ELASTICSEARCH_URL=http://elasticsearch:9200` before starting the stack to enable the API's search route. In PowerShell use `$env:COMPOSE_ELASTICSEARCH_URL = 'http://elasticsearch:9200'`. If another project is running, choose unused host ports using the variables in `.env.example`.

```sh
docker compose --profile kafka config --quiet
docker compose -p sis4-kafka --profile kafka up -d --build api relay kafka-indexer
docker compose -p sis4-kafka --profile kafka exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group catalog-es-indexer
```

The topic initializer creates both topics before workers start. Check both workers at `/readyz` and `/metrics` on ports 19091 and 19092 by default. Create or update a fixture product and check its version in Elasticsearch. A malformed test message on the product topic should appear in the DLQ. A subsequent valid snapshot for the same key should still reach Elasticsearch. Use a disposable project for this check.

Run `go test ./...`, `go test -race ./...`, and `go vet ./...`. The Kafka unit tests control producer acknowledgements, version conflicts, retries, DLQ failures, and offset commit ordering. The PostgreSQL integration suite also verifies that an earlier leased or delayed version blocks later claims for the same product.

The SIS #4 Step 2 checks passed on Windows with Go 1.26.11 and Docker Desktop. Compose validation, the unit suite, the race detector, and `go vet ./...` passed. The live Compose smoke verified readiness for both workers, product versions reaching Elasticsearch, the original malformed record and its coordinates in the DLQ, a later version reaching Elasticsearch on the same key, and zero committed-offset lag on that partition. Both workers exited with status zero on SIGTERM. All eight PostgreSQL integration tests passed, including replica routing, PgBouncer, and the ordered relay claim. A separate `search` profile smoke verified default direct indexing with no Kafka services running. These checks did not measure throughput or test multi-broker failure.

## Kubernetes load and failure experiments

The [SIS #4 load report](../benchmarks/results/sis4/k8s-step4/summary.md) contains the reproducible Windows k6 and Kubernetes commands, fixture counts, raw results, and the observed latency bottleneck. Use a fresh result directory under `benchmarks/results/sis4/` and a disposable `catalog` namespace. The chaos runner temporarily scales dependencies and changes API limits. It restores the defaults and checks can be repeated with `--suite cache`, `--suite resilience`, `--suite limits`, or `--suite hpa`.

# Product Catalog

A Go product catalog with PostgreSQL 17, an optional hot standby and Redis cache, and a separate Elasticsearch indexer. The repository includes the SIS #3 tuning lab, deterministic data generation, raw query-plan collection, and repeatable SQL and HTTP workloads.

## SIS #4 — Scale-out and Resilience

SIS #4 adds Redis miss coalescing, API rate limits, circuit breakers and bulkheads, a Kafka outbox relay and Elasticsearch consumer with a DLQ, Prometheus metrics, and Kubernetes deployment with CPU-based autoscaling. In the local load test the API scaled from one to four pods and completed 2,261.33 reads/s at p99 378.14 ms on a 50,000-product fixture.

[Final SIS #4 report](docs/SIS4-REPORT.md) · [Kubernetes deployment and HPA](docs/k8s.md) · [Load test results and raw evidence](benchmarks/results/sis4/k8s-step4/summary.md)

## SIS #3 benchmark highlights

| Experiment | Reference | Compared configuration |
|---|---:|---:|
| Read p99 on 1,000,000 products at matched SQL load | 696.34 ms with mandatory indexes | 18.22 ms with workload indexes |
| Isolated cleanup of 40,450 eligible rows | 188.17 ms with DELETE | 31.43 ms with guarded weekly DROP |
| HTTP read p99 at about 430 requests/s | 6.47 ms with primary-only routing | 3.20 ms with a hot standby |

The index comparison used three 120-second measurements per variant. The later figures come from short exploratory runs on 500,000 products. The design targets 10,000 API reads/s, 20 writes/s, p99 below 80 ms, and 99.95% availability. Those targets remain unverified at peak load.

[Engineering report](docs/REPORT.md) · [Excalidraw presentation](docs/EXCALIDRAW-FINAL.md) · [Architecture](docs/architecture.md) · [Benchmark evidence](benchmarks/results/README.md)

## Run locally

Use Docker with Compose v2. On Windows, use Docker Desktop with Linux containers and the WSL2 backend. The Docker commands work in PowerShell and Bash. Python 3.10+ runs the benchmark driver. Install Go 1.26.11 and a C compiler for local race testing.

```sh
docker compose --profile bench up -d --build --wait api bench
python benchmarks/scripts/bench.py seed --project sis3-catalog --products 10000
curl -f http://localhost:8080/readyz
curl -f 'http://localhost:8080/v1/products/1?fresh=true'
curl -f 'http://localhost:8080/v1/categories/9/products?in_stock=true&limit=5'
```

Use `curl.exe` in Windows PowerShell if `curl` is an alias. Omit `--products` for the one-million-row dataset. Seeding requires empty catalog tables and aborts if it finds existing data. Compose applies the migrations automatically. `docker compose stop` preserves the data volumes.

## Optional services

Copy [.env.example](.env.example) to `.env` and uncomment the aliases for the enabled options. The profiles are independent.

| Profile | Set in `.env` or the shell | Start |
|---|---|---|
| `replica` | `COMPOSE_REPLICA_DATABASE_URL` | `docker compose --profile replica up -d standby api` |
| `pooler` | `COMPOSE_PRIMARY_DATABASE_URL` pointing to PgBouncer | `docker compose --profile pooler up -d pgbouncer api` |
| `search` | `COMPOSE_ELASTICSEARCH_URL` and optionally `COMPOSE_REDIS_URL` | `docker compose --profile search up -d --build api indexer` |
| `monitoring` | Grafana opens at http://localhost:3000 | `docker compose --profile monitoring up -d prometheus grafana` |

On a fresh search environment, pass `--index-seed` to seed every product for indexing. For an existing catalog, see [architecture](docs/architecture.md#search-rebuild). New API writes always create an outbox event. Grafana uses `admin` / `catalog-lab` in the local stack. The Compose credentials and single-node dependencies are for local use.

## Verify

```sh
gofmt -w cmd internal migrations tests
go vet ./...
go test ./...
go test -race ./...
```

The [integration instructions](docs/testing.md) set the PostgreSQL, standby and PgBouncer URLs and exercise the live API and search stack. See [API examples](docs/api.md), [database design](docs/database-design.md), [course mapping](docs/course-mapping.md), [benchmark commands](docs/benchmark-methodology.md), and the [local Kubernetes and HPA guide](docs/k8s.md).

## AI Usage

Codex helped generate and revise the Go implementation, Kubernetes manifests, and load-test scripts, and analyze the collected telemetry. The generated outputs and reported measurements were verified locally through test runs and checks against the raw evidence.

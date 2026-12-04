"""Prepare the reproducible SIS #4 fixture in a disposable catalog namespace."""

import argparse
from collections import Counter
import json
from pathlib import Path
import subprocess
import time


ROOT = Path(__file__).resolve().parents[2]
RESULTS = ROOT / "benchmarks/results/sis4"
KUBE = ["kubectl", "--context", "docker-desktop", "-n", "catalog"]


def kubectl(*args, data=None, timeout=90):
    result = subprocess.run(
        [*KUBE, *args], input=data, capture_output=True,
        encoding="utf-8", check=True, timeout=timeout,
    )
    return result.stdout


def sql(statement, *variables, timeout=90):
    return kubectl(
        "exec", "-i", "deployment/postgres", "--", "psql", "-XAtq", "-v",
        "ON_ERROR_STOP=1", "-U", "catalog", "-d", "catalog", *variables,
        data=statement, timeout=timeout,
    ).strip()


def elastic(path, data=None, content_type="application/json"):
    args = ["exec", "-i", "deployment/elasticsearch", "-c", "elasticsearch", "--",
            "curl", "-fsS", "--max-time", "40"]
    if data is not None:
        args.extend(["-H", f"Content-Type: {content_type}", "--data-binary", "@-"])
    return json.loads(kubectl(*args, f"http://127.0.0.1:9200{path}", data=data))


def save(path, value):
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def fixture(products, out):
    count = int(sql("SELECT count(*) FROM products;"))
    if count == 0:
        seed = (ROOT / "benchmarks/sql/seed.sql").read_text(encoding="utf-8")
        (out / "seed-postgres.log").write_text(
            sql(seed, "-v", f"products={products}", "-v", "index_seed=false"), encoding="utf-8"
        )
    shape = [int(value) for value in sql(
        """SELECT count(*), min(id), max(id), count(*) FILTER (WHERE left(sku, 4) = 'CAT-'),
           (SELECT count(*) FROM categories), (SELECT count(*) FROM brands) FROM products;"""
    ).split("|")]
    if shape[:4] != [products, 1, products, products]:
        raise RuntimeError(f"Expected the benchmark fixture, found product counts/range {shape[:4]}")
    bulk_attempts = Counter()
    index = "/catalog-products-v1"
    before = elastic(f"{index}/_count")["count"]
    if before < products:
        # Load the initial projection in bulk. Live changes still go through the relay.
        rows = sql(
            "SELECT jsonb_build_object('index', jsonb_build_object('_id', id::text, "
            "'version', version, 'version_type', 'external'))::text || chr(10) || "
            "to_jsonb(p)::text FROM products p ORDER BY id;",
            timeout=180,
        ).splitlines()
        for start in range(0, len(rows), 2000):
            reply = elastic(
                f"{index}/_bulk?filter_path=errors,items.index.status,items.index.error.type",
                "\n".join(rows[start:start + 2000]) + "\n", "application/x-ndjson",
            )
            for item in reply["items"]:
                status = item["index"]["status"]
                bulk_attempts[str(status)] += 1
                if status not in (200, 201) and not (
                    status == 409 and item["index"]["error"]["type"] == "version_conflict_engine_exception"
                ):
                    raise RuntimeError(f"Bulk indexing failed: {item}")
        elastic(f"{index}/_refresh", "")
    es_count = elastic(f"{index}/_count")["count"]
    deadline = time.monotonic() + 120
    while int(sql("SELECT count(*) FROM outbox WHERE processed_at IS NULL;")):
        if time.monotonic() >= deadline:
            raise RuntimeError("The seed outbox did not drain")
        time.sleep(2)
    evidence = {
        "products": shape[0], "first_id": shape[1], "last_id": shape[2],
        "categories": shape[4], "brands": shape[5], "indexed_before_bulk": before,
        "indexed_products": es_count, "bulk_status_counts": bulk_attempts,
        "pending_outbox": 0, "seed_sql": "benchmarks/sql/seed.sql", "index_seed": False,
    }
    save(out / "dataset.json", evidence)
    if es_count != products:
        raise RuntimeError(f"Expected {products} indexed products, found {es_count}")
    print(json.dumps(evidence))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--products", type=int, default=50000)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    destination = args.out.resolve()
    if not destination.is_relative_to(RESULTS) or destination == RESULTS:
        parser.error("--out must be a run directory under benchmarks/results/sis4")
    destination.mkdir(parents=True, exist_ok=True)
    fixture(args.products, destination)

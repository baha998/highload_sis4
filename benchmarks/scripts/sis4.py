"""Run the SIS #4 load, chaos and autoscaling experiments on Docker Desktop."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import time

from sis4_seed import ROOT, RESULTS, KUBE, elastic, kubectl, save, sql


PG_SAMPLE = """
SELECT json_build_object(
    'db', (SELECT row_to_json(d) FROM (SELECT numbackends, xact_commit, blks_read, blks_hit,
           tup_returned, temp_bytes, blk_read_time FROM pg_stat_database WHERE datname=current_database()) d),
    'outbox_pending', (SELECT count(*) FROM outbox WHERE processed_at IS NULL),
    'card_statements', (SELECT coalesce(sum(calls), 0) FROM pg_stat_statements
                        WHERE query LIKE 'SELECT id, sku,%FROM products WHERE id=$1'),
    'pg_stat_statements', (SELECT coalesce(json_agg(s), '[]') FROM
        (SELECT left(query, 400) AS query, calls, total_exec_time, mean_exec_time, shared_blks_read
         FROM pg_stat_statements ORDER BY total_exec_time DESC LIMIT 18) s)
);
"""


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def optional(call):
    try:
        return call()
    except (subprocess.SubprocessError, OSError, ValueError) as error:
        stderr = getattr(error, "stderr", None)
        if isinstance(stderr, bytes):
            stderr = stderr.decode("utf-8", errors="replace")
        return {"error": str(error), "stderr": stderr}


class Lab:
    def __init__(self, out, k6, products):
        self.out = out
        self.k6 = str(k6.resolve())
        self.products = products
        self.node = json.loads(kubectl("get", "nodes", "-o", "json"))["items"][0]["metadata"]["name"]
        self.settings = set()
        self.events = out / "events.jsonl"

    def event(self, action, **fields):
        item = {"at": timestamp(), "action": action, **fields}
        with self.events.open("a", encoding="utf-8") as file:
            file.write(json.dumps(item) + "\n")
        print(json.dumps(item), flush=True)

    def scale(self, workload, replicas):
        self.event("scale_requested", workload=workload, replicas=replicas)
        kubectl("scale", f"deployment/{workload}", f"--replicas={replicas}")
        self.event("scale_applied", workload=workload, replicas=replicas)

    def rollout(self, workload):
        kubectl("rollout", "status", f"deployment/{workload}", "--timeout=110s", timeout=120)

    def wait_for_single_api(self):
        for _ in range(30):
            deploy = json.loads(kubectl("get", "deploy", "api", "-o", "json"))
            pods = json.loads(kubectl("get", "pods", "-l", "app.kubernetes.io/name=api", "-o", "json"))["items"]
            if deploy["spec"]["replicas"] == deploy["status"].get("readyReplicas") == len(pods) == 1:
                return
            time.sleep(2)
        raise RuntimeError("The API did not settle at one Ready replica")

    def resize_hpa(self, replicas):
        self.event("hpa_max_replicas", replicas=replicas)
        kubectl("patch", "hpa", "api", "--type=merge", "-p", json.dumps({"spec": {"maxReplicas": replicas}}))

    def env(self, **settings):
        self.event("api_environment", changes=settings)
        overrides = [f"{key}={value}" if value is not None else f"{key}-" for key, value in settings.items()]
        self.settings.update(key for key, value in settings.items() if value is not None)
        kubectl("set", "env", "deployment/api", *overrides)
        self.settings.difference_update(key for key, value in settings.items() if value is None)
        self.rollout("api")
        self.wait_for_single_api()

    def cadvisor(self):
        body = kubectl("get", "--raw", f"/api/v1/nodes/{self.node}/proxy/metrics/cadvisor", timeout=9)
        prefixes = ("container_cpu_usage_seconds_total{", "container_cpu_cfs_periods_total{",
                    "container_cpu_cfs_throttled_periods_total{", "container_cpu_cfs_throttled_seconds_total{",
                    "container_memory_working_set_bytes{")
        return "\n".join(line for line in body.splitlines() if line.startswith(prefixes) and 'namespace="catalog"' in line)

    def snapshot(self, path, *, database=False):
        started = timestamp()
        pods = json.loads(kubectl("get", "pods", "-o", "json", timeout=9))["items"]
        apps = {}
        for pod in pods:
            labels = pod["metadata"].get("labels", {})
            app = labels.get("app.kubernetes.io/name")
            if pod["status"]["phase"] == "Running" and app in ("api", "relay", "kafka-indexer"):
                apps[pod["metadata"]["name"]] = 8080 if app == "api" else 9091
        with ThreadPoolExecutor(max_workers=10) as pool:
            tasks = {
                "hpa": pool.submit(optional, lambda: json.loads(kubectl("get", "hpa", "api", "-o", "json", timeout=9))),
                "top": pool.submit(optional, lambda: kubectl("top", "pods", timeout=9)),
                "cadvisor": pool.submit(optional, self.cadvisor),
            }
            if database:
                tasks["postgres"] = pool.submit(optional, lambda: json.loads(sql(PG_SAMPLE, timeout=9)))
            scrape = {
                name: pool.submit(optional, lambda n=name, p=port: kubectl(
                    "get", "--raw", f"/api/v1/namespaces/catalog/pods/{n}:{p}/proxy/metrics", timeout=9
                )) for name, port in apps.items()
            }
            evidence = {key: future.result() for key, future in tasks.items()}
            evidence["prometheus"] = {name: future.result() for name, future in scrape.items()}
        evidence["started_at"] = started
        evidence["finished_at"] = timestamp()
        evidence["pods"] = [{"name": pod["metadata"]["name"], "phase": pod["status"]["phase"],
                             "deleted_at": pod["metadata"].get("deletionTimestamp"),
                             "start_time": pod["status"].get("startTime"),
                             "ready": any(condition["type"] == "Ready" and condition["status"] == "True"
                                          for condition in pod["status"].get("conditions", []))}
                            for pod in pods]
        save(path, evidence)

    def case(self, name, *, mode="reads", seconds=36, rate=240, interval=10, actions=(), **settings):
        directory = self.out / name
        directory.mkdir()
        self.snapshot(directory / "before.json", database=True)
        params = {
            "MODE": mode, "PRODUCTS": str(self.products), "SECONDS": str(seconds),
            "RATE": str(rate), "BUCKET_SECONDS": str(interval),
            "BASE_URL": "http://localhost:8080", "SUMMARY_PATH": str(directory / "k6.json"),
            "K6_NO_USAGE_REPORT": "true", **{k: str(v) for k, v in settings.items()},
        }
        command = [self.k6, "run", "--quiet", str(ROOT / "benchmarks/k6/sis4.js")]
        save(directory / "parameters.json", {k: v for k, v in params.items() if k != "SUMMARY_PATH"})
        self.event("case_started", case=name, mode=mode, seconds=seconds, rate=rate)
        with (directory / "k6.log").open("wb") as log:
            process = subprocess.Popen(command, env={**os.environ, **params}, stdout=log, stderr=subprocess.STDOUT)
            start = time.monotonic()
            next_snapshot = interval
            action_queue = iter(actions)
            next_action = next(action_queue, None)
            try:
                while process.poll() is None:
                    elapsed = time.monotonic() - start
                    if next_action and elapsed >= next_action[0]:
                        next_action[1](directory)
                        next_action = next(action_queue, None)
                    if elapsed >= next_snapshot:
                        self.snapshot(directory / f"sample-{int(elapsed):03}.json")
                        next_snapshot += interval
                        while next_snapshot <= elapsed:
                            next_snapshot += interval
                    time.sleep(0.2)
                if process.returncode:
                    raise RuntimeError(f"k6 exited {process.returncode}: {directory / 'k6.log'}")
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=10)
        self.snapshot(directory / "after.json", database=True)
        self.event("case_finished", case=name)
        return directory

    def cache(self, seconds, warmup):
        self.case("cache-warmup-off", seconds=warmup, FRESH="true")
        self.case("cache-off", seconds=seconds, FRESH="true")
        self.case("cache-warmup-on", seconds=warmup)
        self.case("cache-on", seconds=seconds)
        keys = [f"catalog:v1:{{{self.products - 2000 - wave}}}:card" for wave in range(6)]
        kubectl("exec", "deploy/redis", "--", "redis-cli", "DEL", *keys)
        self.case("stampede", mode="stampede", seconds=10)

    def offsets(self, path):
        body = kubectl("exec", "deploy/kafka", "-c", "kafka", "--", "env",
                       "KAFKA_HEAP_OPTS=-Xms32m -Xmx128m", "/opt/kafka/bin/kafka-consumer-groups.sh",
                       "--bootstrap-server", "kafka:9092", "--describe", "--group", "catalog-es-indexer")
        path.write_text(body, encoding="utf-8")
        return [int(match.group(1)) for line in body.splitlines()
                if (match := re.match(r"^catalog-es-indexer\s+product\.events\s+\d+\s+\d+\s+\d+\s+(\d+)", line))]

    def wait_for_lag(self, path):
        for _ in range(12):
            lag = self.offsets(path)
            if lag and not any(lag) and sql("SELECT count(*) FROM outbox WHERE processed_at IS NULL;") == "0":
                return lag
            time.sleep(3)
        raise RuntimeError(f"Consumer backlog did not reach zero: {lag}")

    def stale_writes(self):
        rows = sql("SELECT id,version FROM products WHERE id > (SELECT max(id)-1000 FROM products) AND version > 1 ORDER BY id;")
        expected = dict(row.split("|") for row in rows.splitlines())
        if not expected:
            return {}
        docs = elastic("/catalog-products-v1/_mget?_source=false", json.dumps({"ids": list(expected)}))["docs"]
        return {doc["_id"]: {"postgres_version": int(expected[doc["_id"]]), "elasticsearch_version": doc.get("_version")}
                for doc in docs if doc.get("_version") != int(expected[doc["_id"]])}

    def resilience(self):
        self.case("redis-outage", seconds=72, interval=5, actions=[
            (15, lambda _: self.scale("redis", 0)), (40, lambda _: self.scale("redis", 1)),
        ])
        self.rollout("redis")

        def pause(directory):
            self.snapshot(directory / "pre-consumer-pause.json", database=True)
            self.scale("kafka-indexer", 0)

        def resume(directory):
            self.offsets(directory / "offsets-while-paused.txt")
            self.rollout("elasticsearch")
            self.scale("kafka-indexer", 1)

        directory = self.case("es-outage", mode="es", seconds=132, rate=170, interval=5, actions=[
            (15, lambda _: self.scale("elasticsearch", 0)), (27, pause),
            (40, lambda _: self.scale("elasticsearch", 1)), (79, resume),
        ])
        self.rollout("kafka-indexer")
        lag = self.wait_for_lag(directory / "offsets-after-resume.txt")
        stale = self.stale_writes()
        save(directory / "projection-before-replay.json", {"lag": lag, "stale": stale})
        if stale:
            touched = sql(
                """UPDATE outbox o SET processed_at=NULL, available_at='-infinity',
                       attempts=0, last_error=NULL FROM products p
                   WHERE o.product_id=p.id AND o.product_version=p.version
                     AND o.processed_at IS NOT NULL AND p.id=ANY(string_to_array(:'ids', ',')::bigint[])
                   RETURNING o.product_id;""",
                "-v", f"ids={','.join(stale)}",
            ).splitlines()
            self.event("replay_stale_fixture_versions", products=len(touched))
            for _ in range(20):
                if not self.stale_writes():
                    break
                time.sleep(2)
            remaining = self.stale_writes()
            save(directory / "projection-after-replay.json", {"requeued": touched, "stale": remaining})
            if remaining:
                raise RuntimeError("Some benchmark writes did not reach Elasticsearch after replay")
            self.wait_for_lag(directory / "offsets-after-replay.txt")

    def limits(self):
        self.env(RATE_LIMIT_RPS=25, RATE_LIMIT_BURST=12)
        self.case("rate-limit", mode="rate", seconds=12, rate=180, interval=4)
        self.env(RATE_LIMIT_RPS=None, RATE_LIMIT_BURST=None)
        self.env(MAX_SEARCH_IN_FLIGHT=1)
        self.case("bulkhead", mode="bulkhead", seconds=16, rate=180, interval=4)
        self.env(MAX_SEARCH_IN_FLIGHT=None)

    def restore(self, hpa_max, pinned):
        for name in ("redis", "elasticsearch", "kafka-indexer"):
            try:
                desired = kubectl("get", "deploy", name, "-o", "jsonpath={.spec.replicas}").strip()
                if desired != "1":
                    self.scale(name, 1)
                self.rollout(name)
            except (subprocess.SubprocessError, OSError) as error:
                self.event("restore_failed", workload=name, error=str(error))
        if self.settings:
            self.env(**dict.fromkeys(sorted(self.settings)))
        if pinned:
            self.resize_hpa(hpa_max)

    def run(self, suite, cache_seconds, cache_warmup, peak):
        hpa = json.loads(kubectl("get", "hpa", "api", "-o", "json"))["spec"]
        save(self.out / f"hpa-original-{suite}.json", hpa)
        if hpa["minReplicas"] != 1 or hpa["maxReplicas"] != 4 or hpa["metrics"][0]["resource"]["target"]["averageUtilization"] != 60:
            raise RuntimeError("Expected the default HPA configuration of 1-4 replicas at 60% CPU")
        for name in ("redis", "elasticsearch", "kafka-indexer"):
            if kubectl("get", "deploy", name, "-o", "jsonpath={.spec.replicas}").strip() != "1":
                raise RuntimeError(f"Expected exactly one replica of {name}")
        deploy = json.loads(kubectl("get", "deploy", "api", "-o", "json"))
        keys = {item["name"] for item in deploy["spec"]["template"]["spec"]["containers"][0]["env"]}
        if keys & {"RATE_LIMIT_RPS", "RATE_LIMIT_BURST", "MAX_SEARCH_IN_FLIGHT"}:
            raise RuntimeError("Refusing to overwrite existing API overrides")
        if int(sql("SELECT count(*) FROM products;")) != self.products:
            raise RuntimeError("Product count differs from the expected fixture")
        pinned = False
        try:
            if suite in ("all", "cache", "resilience", "limits"):
                pinned = True
                self.resize_hpa(1)
                self.rollout("api")
                self.wait_for_single_api()
            if suite in ("all", "cache"):
                self.cache(cache_seconds, cache_warmup)
            if suite in ("all", "resilience"):
                self.resilience()
            if suite in ("all", "resilience", "limits"):
                self.limits()
            if pinned:
                self.resize_hpa(hpa["maxReplicas"])
                pinned = False
            if suite in ("all", "hpa"):
                self.case("hpa", mode="hpa", seconds=180, interval=10, PEAK=peak)
        finally:
            self.restore(hpa["maxReplicas"], pinned)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--k6", type=Path, required=True)
    parser.add_argument("--products", type=int, default=50000)
    parser.add_argument("--suite", choices=("all", "cache", "resilience", "limits", "hpa"), default="all")
    parser.add_argument("--cache-seconds", type=int, default=36)
    parser.add_argument("--cache-warmup", type=int, default=12)
    parser.add_argument("--peak", type=int, default=2300)
    args = parser.parse_args()
    destination = args.out.resolve()
    if not destination.is_relative_to(RESULTS) or destination == RESULTS:
        parser.error("--out must be a run directory under benchmarks/results/sis4")
    destination.mkdir(parents=True, exist_ok=True)
    Lab(destination, args.k6, args.products).run(args.suite, args.cache_seconds, args.cache_warmup, args.peak)

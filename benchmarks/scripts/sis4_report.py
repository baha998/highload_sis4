"""Summarize SIS #4 k6 JSON and Prometheus/Kubernetes snapshots without resampling."""

import argparse
import csv
from datetime import datetime
import json
from pathlib import Path
import re

from sis4_seed import RESULTS, save


def read(path):
    return json.loads(path.read_text(encoding="utf-8-sig"))


def number(series, name, labels=()):
    prefix = name + ("{" if labels else "")
    return sum(
        float(line.rpartition("}")[2].split()[0] if "}" in line else line.split()[1])
        for line in series.splitlines()
        if (line.startswith(prefix) if labels else line.startswith(name + " ") or line.startswith(name + "{"))
        and all(label in line.rpartition("}")[0] for label in labels)
    )


def delta(before, after, name, *labels, prefix="api-"):
    left = before.get("prometheus", {})
    right = after.get("prometheus", {})
    values = [
        max(0, number(right[pod], name, labels) - number(value, name, labels))
        for pod, value in left.items() if pod.startswith(prefix)
        and isinstance(value, str) and isinstance(right.get(pod), str)
        and number(right[pod], "process_start_time_seconds") == number(value, "process_start_time_seconds")
    ]
    return sum(values) if values else None


def pod_value(snapshot, pod, name, container):
    text = snapshot.get("cadvisor")
    if not isinstance(text, str):
        return None
    labels = (f'pod="{pod}"', f'container="{container}"')
    if not any(line.startswith(name + "{") and all(label in line for label in labels) for line in text.splitlines()):
        return None
    return number(text, name, labels)


def cpu_sample(snapshot, pod, container):
    text = snapshot.get("cadvisor")
    if not isinstance(text, str):
        return None
    for line in text.splitlines():
        if (line.startswith("container_cpu_usage_seconds_total{") and f'pod="{pod}"' in line
                and f'container="{container}"' in line and 'cpu="total"' in line):
            fields = line.partition("}")[2].split()
            if len(fields) >= 2:
                return float(fields[0]), int(fields[1])
    return None


def pod_cpu_rates(before, after, container):
    rates = {}
    for pod in after["pods"]:
        name = pod["name"]
        if not name.startswith(container + "-"):
            continue
        older, newer = cpu_sample(before, name, container), cpu_sample(after, name, container)
        if older and newer and newer[1] > older[1] and newer[0] >= older[0]:
            rates[name] = round(1_000_000 * (newer[0] - older[0]) / (newer[1] - older[1]), 3)
    return rates


def cgroup_delta(before, after, container, name):
    common = {
        pod["name"] for pod in before["pods"] if pod["name"].startswith(container + "-")
    } & {pod["name"] for pod in after["pods"]}
    values = []
    for pod in common:
        a, b = pod_value(before, pod, name, container), pod_value(after, pod, name, container)
        if a is not None and b is not None and b >= a:
            values.append(b - a)
    return sum(values) if values else None


def difference(before, after):
    return (datetime.fromisoformat(after["started_at"]) - datetime.fromisoformat(before["started_at"])).total_seconds()


def ratio(a, b, factor=1):
    return round(factor * a / b, 4) if a is not None and b else None


def host_load(before, after):
    result = {}
    for name in ("api", "postgres"):
        rates = pod_cpu_rates(before, after, name)
        periods = cgroup_delta(before, after, name, "container_cpu_cfs_periods_total")
        throttle = cgroup_delta(before, after, name, "container_cpu_cfs_throttled_periods_total")
        result[f"{name}_cpu_millicores"] = round(sum(rates.values()), 3) if rates else None
        result[f"{name}_cpu_sampled_pods"] = len(rates)
        result[f"{name}_throttled_period_pct"] = ratio(throttle, periods, 100)
    acq = delta(before, after, "catalog_db_acquire_duration_seconds_count", 'pool="primary"', 'outcome="ok"')
    acq_sum = delta(before, after, "catalog_db_acquire_duration_seconds_sum", 'pool="primary"', 'outcome="ok"')
    fast = delta(before, after, "catalog_db_acquire_duration_seconds_bucket",
                 'pool="primary"', 'outcome="ok"', 'le="0.005"')
    result["db_acquire_count"] = acq
    result["avg_db_acquire_ms"] = ratio(acq_sum, acq, 1000)
    result["db_acquire_over_5ms"] = max(0, acq - fast) if acq is not None and fast is not None else None
    db_calls = delta(before, after, "catalog_db_query_duration_seconds_count", 'pool="primary"', 'outcome="ok"')
    db_sum = delta(before, after, "catalog_db_query_duration_seconds_sum", 'pool="primary"', 'outcome="ok"')
    result["db_query_count"] = db_calls
    result["avg_db_query_ms"] = ratio(db_sum, db_calls, 1000)
    return result


def measurements(directory):
    run = read(directory / "k6.json")
    metrics = run["metrics"]
    params = read(directory / "parameters.json")
    seconds = int(params["SECONDS"])
    interval = int(params["BUCKET_SECONDS"])
    drops = metrics.get("dropped_iterations", {}).get("values", {}).get("count", 0)
    cases = []
    for key, trend in metrics.items():
        if not key.startswith("sis4_latency_"):
            continue
        scope, route = key.removeprefix("sis4_latency_").split("_", 1)
        values = trend["values"]
        count = values.get("count", 0)
        if not count:
            continue
        span = (run["state"]["testRunDurationMs"] / 1000 if params["MODE"] == "stampede" else seconds)
        if scope.startswith("w") and scope[1:].isdigit():
            span = min(interval, max(0, seconds - int(scope[1:]) * interval))
        span = {"warm": 30, "ramp": 40, "peak": 80, "cool": 30}.get(scope, span)
        cases.append({
            "case": directory.name, "scope": scope, "route": route, "count": int(count),
            "rps": ratio(count, span), "p50_ms": round(values["med"], 4), "p95_ms": round(values["p(95)"], 4),
            "p99_ms": round(values["p(99)"], 4),
            "error_pct": round(metrics[f"sis4_error_{scope}_{route}"]["values"]["rate"] * 100, 4),
            "status_503": int(metrics[f"sis4_503_{scope}_{route}"]["values"]["passes"]),
            "status_429": int(metrics[f"sis4_429_{scope}_{route}"]["values"]["passes"]),
            "dropped_iterations_run": drops,
        })
    return cases


def summarize(out):
    rows, evidence, timeline = [], {}, []
    for directory in sorted(out.iterdir()):
        if not (directory / "k6.json").is_file() or not (directory / "after.json").is_file():
            continue
        rows.extend(measurements(directory))
        b, a = read(directory / "before.json"), read(directory / "after.json")
        d = host_load(b, a)
        hits = delta(b, a, "catalog_cache_requests_total", 'outcome="hit"')
        misses = delta(b, a, "catalog_cache_requests_total", 'outcome="miss"')
        d.update({
            "cache_hits": hits, "cache_misses": misses,
            "cache_hit_pct": ratio(hits, hits + misses, 100) if hits is not None and misses is not None else None,
            "cache_bypass": delta(b, a, "catalog_cache_requests_total", 'outcome="bypass"'),
            "cache_errors": delta(b, a, "catalog_cache_requests_total", 'outcome="error"'),
            "shared_followers": delta(b, a, "catalog_cache_singleflight_shared_total"),
            "http_rate_limited": delta(b, a, "catalog_http_rate_limited_total"),
            "search_bulkhead_rejects": delta(b, a, "catalog_bulkhead_rejected_total", 'pool="search"'),
        })
        if "card_statements" in b.get("postgres", {}) and "card_statements" in a.get("postgres", {}):
            d["postgres_card_queries"] = a["postgres"]["card_statements"] - b["postgres"]["card_statements"]
        d["circuit_transitions"] = {
            f"{dep}:{frm}->{to}": count
            for dep in ("redis", "elasticsearch")
            for frm, to in (("closed", "open"), ("open", "half_open"), ("half_open", "closed"), ("half_open", "open"))
            if (count := delta(b, a, "catalog_circuit_breaker_transitions_total",
                               f'dependency="{dep}"', f'from="{frm}"', f'to="{to}"'))
        }
        if (directory / "pre-consumer-pause.json").exists():
            pause = read(directory / "pre-consumer-pause.json")
            d["dlq_before_consumer_pause"] = delta(b, pause, "catalog_kafka_dlq_total", prefix="kafka-indexer-")
        evidence[directory.name] = d
        samples = [b, *(read(file) for file in sorted(directory.glob("sample-*.json"))), a]
        log = (directory / "k6.log").read_text(encoding="utf-8", errors="replace")
        marker = re.search(r"SIS4_SETUP_UTC_MS=(\d+)", log)
        if not marker:
            continue
        start = int(marker.group(1)) / 1000
        for prev, cur in zip(samples, samples[1:]):
            hpa = cur["hpa"].get("status", {})
            cpu = next((m["resource"]["current"].get("averageUtilization")
                        for m in hpa.get("currentMetrics", []) if m.get("resource", {}).get("name") == "cpu"), None)
            gauges = {"redis": None, "elasticsearch": None}
            for dep in gauges:
                matches = [
                    int(number(text, "catalog_circuit_breaker_state", (f'dependency="{dep}"',)))
                    for pod, text in cur["prometheus"].items() if pod.startswith("api-")
                    and isinstance(text, str) and f'catalog_circuit_breaker_state{{dependency="{dep}"}}' in text
                ]
                gauges[dep] = max(matches, default=None)
            timeline.append({
                "case": directory.name, "at": cur["started_at"],
                "elapsed_seconds": round(datetime.fromisoformat(cur["started_at"]).timestamp() - start, 2),
                "hpa_cpu_pct": cpu, "hpa_current": hpa.get("currentReplicas"), "hpa_desired": hpa.get("desiredReplicas"),
                "ready_api_pods": sum(p["ready"] and not p["deleted_at"]
                                     for p in cur["pods"] if p["name"].startswith("api-")),
                "redis_breaker": gauges["redis"], "elasticsearch_breaker": gauges["elasticsearch"],
                **host_load(prev, cur),
            })
        if directory.name == "hpa":
            peak_start = min(samples, key=lambda s: abs(datetime.fromisoformat(s["started_at"]).timestamp() - start - 80))
            peak_end = min(samples, key=lambda s: abs(datetime.fromisoformat(s["started_at"]).timestamp() - start - 150))
            if difference(peak_start, peak_end) > 0:
                d["steady_peak"] = {
                    **host_load(peak_start, peak_end),
                    "start_seconds": round(datetime.fromisoformat(peak_start["started_at"]).timestamp() - start, 2),
                    "end_seconds": round(datetime.fromisoformat(peak_end["started_at"]).timestamp() - start, 2),
                    "api_cpu_per_pod_millicores": pod_cpu_rates(peak_start, peak_end, "api"),
                }
                start_metrics, end_metrics = peak_start["prometheus"], peak_end["prometheus"]
                d["steady_peak"]["api_reads_per_pod"] = {
                    name: sum(number(end_metrics[name], "catalog_http_requests_total", (route,))
                              - number(value, "catalog_http_requests_total", (route,))
                              for route in ('route="GET /v1/products/{id}"',
                                            'route="GET /v1/categories/{id}/products"'))
                    for name, value in start_metrics.items()
                    if name.startswith("api-") and isinstance(value, str) and isinstance(end_metrics.get(name), str)
                }
                d["steady_peak"]["cache_bypass"] = delta(
                    peak_start, peak_end, "catalog_cache_requests_total", 'outcome="bypass"'
                )
                d["steady_peak"]["cache_errors"] = delta(
                    peak_start, peak_end, "catalog_cache_requests_total", 'outcome="error"'
                )
                d["steady_peak"]["max_sampled_acquired_connections"] = max(
                    (number(text, "catalog_db_pool_connections", ('pool="primary"', 'state="acquired"'))
                     for sample in samples if peak_start["started_at"] <= sample["started_at"] <= peak_end["started_at"]
                     for name, text in sample["prometheus"].items()
                     if name.startswith("api-") and isinstance(text, str)),
                    default=None,
                )
    for name, data in (("k6-results.csv", rows), ("timeline.csv", timeline)):
        if data:
            with (out / name).open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(file, fieldnames=data[0].keys())
                writer.writeheader()
                writer.writerows(data)
    save(out / "evidence.json", evidence)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    destination = args.out.resolve()
    if not destination.is_relative_to(RESULTS) or destination == RESULTS:
        parser.error("--out must be a run directory under benchmarks/results/sis4")
    summarize(destination)

"""Generador de carga con distribución Zipf.

Pocas claves reciben la mayoría de las lecturas (como en una CDN real).
Mezcla escrituras ocasionales para medir obsolescencia. Escribe un CSV con una
fila por operación y devuelve un resumen (hit ratio, percentiles, errores).

    python -m client.cli load --requests 2000 --keys 200 --concurrency 8
"""
from __future__ import annotations

import csv
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from client.api import CdnClient


def zipf_weights(n: int, s: float = 1.1) -> list[float]:
    return [1.0 / (rank ** s) for rank in range(1, n + 1)]


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(round(p / 100 * (len(ordered) - 1))))]


def run(client: CdnClient, requests: int = 1000, keys: int = 100, concurrency: int = 4,
        zipf_s: float = 1.1, write_ratio: float = 0.02, ttl: float = 5, max_stale: float = 10,
        seed: int = 42, out_csv: str | Path | None = None) -> dict:
    rng = random.Random(seed)
    names = [f"obj-{i:04d}" for i in range(keys)]
    weights = zipf_weights(keys, zipf_s)

    latest: dict[str, int] = {}                       # última versión publicada por clave
    lock = threading.Lock()
    for k in names:
        latest[k] = client.put(k, f"{k}:v1", ttl, max_stale)["version"]

    plan = [("put" if rng.random() < write_ratio else "get", rng.choices(names, weights)[0])
            for _ in range(requests)]
    rows: list[dict] = []
    t_start = time.perf_counter()

    def do(i_op):
        i, (op, key) = i_op
        with lock:
            known = latest[key]                       # versión más nueva conocida al empezar
        t0 = time.perf_counter()
        if op == "put":
            res = client.put(key, f"{key}:w{i}", ttl, max_stale)
            ms = (time.perf_counter() - t0) * 1000
            with lock:
                latest[key] = max(latest[key], res["version"])
            return {"i": i, "t_s": round(t0 - t_start, 3), "op": "put", "key": key, "status": 200,
                    "x_cache": "", "edge": "", "version": res["version"], "known_version": known,
                    "stale_version": False, "latency_ms": round(ms, 2)}
        r = client.get(key)
        ms = (time.perf_counter() - t0) * 1000
        return {"i": i, "t_s": round(t0 - t_start, 3), "op": "get", "key": key, "status": r.status,
                "x_cache": r.x_cache, "edge": r.edge_id, "version": r.version,
                "known_version": known, "stale_version": r.ok and r.version < known,
                "latency_ms": round(ms, 2)}

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        rows = list(pool.map(do, enumerate(plan)))
    wall = time.perf_counter() - t_start

    if out_csv:
        Path(out_csv).parent.mkdir(parents=True, exist_ok=True)
        with open(out_csv, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=list(rows[0]))
            w.writeheader()
            w.writerows(rows)

    reads = [r for r in rows if r["op"] == "get"]
    ok = [r for r in reads if r["status"] == 200]
    by_cache: dict[str, int] = {}
    for r in ok:
        by_cache[r["x_cache"]] = by_cache.get(r["x_cache"], 0) + 1
    lat = [r["latency_ms"] for r in reads]
    served = by_cache.get("HIT", 0) + by_cache.get("STALE", 0) + by_cache.get("REVALIDATED", 0)
    return {
        "requests": requests, "reads": len(reads), "writes": len(rows) - len(reads),
        "keys": keys, "concurrency": concurrency, "zipf_s": zipf_s, "seed": seed,
        "wall_s": round(wall, 2), "throughput_rps": round(requests / wall, 1),
        "ok": len(ok), "errors_503": sum(r["status"] == 503 for r in reads),
        "not_found": sum(r["status"] == 404 for r in reads),
        "by_x_cache": by_cache,
        "hit_ratio": round(by_cache.get("HIT", 0) / len(ok), 3) if ok else 0.0,
        "served_without_full_fetch_ratio": round(served / len(ok), 3) if ok else 0.0,
        "stale_version_reads": sum(r["stale_version"] for r in reads),
        "latency_ms": {"p50": round(percentile(lat, 50), 2), "p95": round(percentile(lat, 95), 2),
                       "p99": round(percentile(lat, 99), 2), "max": round(max(lat), 2) if lat else 0},
        "served_by": {e: sum(1 for r in ok if r["edge"] == e) for e in sorted({r["edge"] for r in ok})},
    }

"""Experimentos de la Fase 1: qué hace Ray cuando algo sale mal.

    python -m experiments.run_phase1

Escribe CSV/JSON en experiments/results/. Cada escenario crea su propio
mundo (origen + bordes + router) para que no se contaminen entre sí.

E1  crash de un borde bajo carga        -> ¿el cliente ve errores? ¿cuánto tarda el failover?
E2  partición borde<->origen            -> ventana STALE y paso a 503
E3  concurrencia sobre clave fría       -> single-flight (origen rápido y lento)
E4  borde lento (no muerto)             -> el timeout no distingue lento de caído
E5  reinicio de actor por Ray           -> ¿qué pasa con el estado (la caché)?
"""
import csv
import json
import tempfile
import time
from pathlib import Path

import ray

from edge.edge_actor import Edge
from origin.origin_actor import Origin, OriginService
from router.router_actor import Router

OUT = Path(__file__).parent / "results"


def world(n_edges=2, edge_timeout=5.0, cooldown=5.0, origin_timeout=2.0, origin_cls=None):
    db = str(Path(tempfile.mkdtemp()) / "o.db")
    origin = (origin_cls or Origin).remote(db)
    edges = {f"edge-{c}": Edge.remote(f"edge-{c}", origin, None, origin_timeout)
             for c in "abc"[:n_edges]}
    router = Router.remote(edges, "rendezvous", edge_timeout, cooldown)
    return origin, edges, router


def teardown(*handles):
    for h in handles:
        try:
            ray.kill(h)
        except Exception:
            pass


def write_csv(name, rows):
    with open(OUT / name, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def timed_get(router, key):
    t0 = time.perf_counter()
    r = ray.get(router.get.remote(key), timeout=60)
    return r, (time.perf_counter() - t0) * 1000


def wait_dead(handle):
    from ray.exceptions import RayActorError
    for _ in range(100):
        try:
            ray.get(handle.health.remote(), timeout=2)
        except RayActorError:
            return True
        time.sleep(0.05)
    return False


# ---------------------------------------------------------------- E1
def e1_crash_under_load():
    origin, edges, router = world()
    ray.get(origin.put.remote("k", b"v", 60, 60))
    first, _ = timed_get(router, "k")
    victim = first.edge_id
    rows, kill_i, t_kill = [], 100, None
    t_start = time.perf_counter()
    for i in range(200):
        if i == kill_i:
            ray.kill(edges[victim], no_restart=True)
            t_kill = time.perf_counter()
        r, ms = timed_get(router, "k")
        rows.append({"i": i, "t_ms": round((time.perf_counter() - t_start) * 1000, 1),
                     "after_kill": i >= kill_i, "status": r.status, "x_cache": r.x_cache,
                     "edge": r.edge_id, "latency_ms": round(ms, 2)})
        time.sleep(0.01)
    write_csv("e1_crash_borde.csv", rows)
    pre = [r["latency_ms"] for r in rows if not r["after_kill"]]
    post = [r for r in rows if r["after_kill"]]
    errors = [r for r in rows if r["status"] != 200]
    m = ray.get(router.metrics.remote())
    res = {
        "victim": victim,
        "requests": len(rows),
        "client_visible_errors": len(errors),
        "first_request_after_kill_ms": post[0]["latency_ms"],
        "first_after_kill_x_cache": post[0]["x_cache"],
        "first_after_kill_edge": post[0]["edge"],
        "median_latency_before_ms": sorted(pre)[len(pre) // 2],
        "median_latency_after_ms": sorted(r["latency_ms"] for r in post)[len(post) // 2],
        "x_cache_after_kill": {x: sum(1 for r in post if r["x_cache"] == x)
                               for x in {r["x_cache"] for r in post}},
        "router_failovers": m["failovers"],
        "router_down": m["down"],
        "origin_get_200": ray.get(origin.metrics.remote())["get_200"],
    }
    teardown(origin, router, *edges.values())
    return res


# ---------------------------------------------------------------- E2
def e2_partition():
    origin, edges, router = world(n_edges=1, origin_timeout=1.0)
    edge = edges["edge-a"]
    ray.get(origin.put.remote("k", b"v", 2, 4))      # ttl 2 s, max_stale 4 s
    ray.get(edge.get.remote("k"))                    # llena la caché
    ray.get(edge.set_blocked.remote(["origin"]))
    t0, rows = time.perf_counter(), []
    for _ in range(16):
        t = time.perf_counter()
        r = ray.get(edge.get.remote("k"), timeout=30)
        rows.append({"t_s": round(t - t0, 2), "status": r.status, "x_cache": r.x_cache,
                     "age_s": round(r.age, 2), "latency_ms": round((time.perf_counter() - t) * 1000),
                     "reason": r.stale_reason})
        time.sleep(0.5)
    write_csv("e2_particion.csv", rows)
    ray.get(edge.set_blocked.remote([]))
    healed = ray.get(edge.get.remote("k"))
    first_stale = next((r["t_s"] for r in rows if r["x_cache"] == "STALE"), None)
    first_503 = next((r["t_s"] for r in rows if r["status"] == 503), None)
    res = {"ttl_s": 2, "max_stale_s": 4, "origin_timeout_s": 1.0,
           "first_stale_at_s": first_stale, "first_503_at_s": first_503,
           "stale_latency_ms_typical": next(r["latency_ms"] for r in rows if r["x_cache"] == "STALE"),
           "after_heal": healed.x_cache}
    teardown(origin, router, edge)
    return res


# ---------------------------------------------------------------- E3
def e3_singleflight():
    import time as _t

    class Slow(OriginService):
        def get(self, key, if_none_match=None):
            _t.sleep(0.4)
            return super().get(key, if_none_match)

    out = {}
    for label, cls in (("origen_rapido", Origin), ("origen_lento_400ms", ray.remote(Slow))):
        origin, edges, router = world(n_edges=1, origin_timeout=3.0, origin_cls=cls)
        edge = edges["edge-a"]
        ray.get(origin.put.remote("hot", b"x", 60, 60))
        t0 = time.perf_counter()
        rs = ray.get([edge.get.remote("hot") for _ in range(50)])
        total = (time.perf_counter() - t0) * 1000
        m = ray.get(edge.metrics.remote())
        out[label] = {"peticiones": 50, "ok": sum(r.status == 200 for r in rs),
                      "origin_calls": m["origin_calls"], "coalesced": m["coalesced"],
                      "hit": m["hit"], "miss": m["miss"], "total_ms": round(total)}
        teardown(origin, router, edge)
    return out


# ---------------------------------------------------------------- E4
def e4_slow_edge():
    """edge-a está VIVO pero su origen está aislado y tarda 3 s en rendirse.
    El router tiene timeout de 1 s: no puede distinguir 'lento' de 'caído'."""
    origin, edges, router = world(edge_timeout=1.0, cooldown=4.0, origin_timeout=3.0)
    ray.get(origin.put.remote("k", b"v", 60, 60))
    # clave que rendezvous asigna a edge-a
    from router.policies import rendezvous
    key = next(f"k{i}" for i in range(1000) if rendezvous(f"k{i}", ["edge-a", "edge-b"])[0] == "edge-a")
    ray.get(origin.put.remote(key, b"v", 60, 60))
    ray.get(edges["edge-a"].set_blocked.remote(["origin"]))
    rows = []
    for i in range(6):
        r, ms = timed_get(router, key)
        rows.append({"i": i, "status": r.status, "edge": r.edge_id, "x_cache": r.x_cache,
                     "latency_ms": round(ms)})
        time.sleep(0.2)
    write_csv("e4_borde_lento.csv", rows)
    alive = ray.get(edges["edge-a"].health.remote(), timeout=10)
    m = ray.get(router.metrics.remote())
    res = {"edge_a_sigue_vivo": alive["state"], "router_down": m["down"],
           "primera_peticion_ms": rows[0]["latency_ms"], "segunda_peticion_ms": rows[1]["latency_ms"],
           "servido_por_tras_timeout": rows[0]["edge"], "failovers": m["failovers"]}
    teardown(origin, router, *edges.values())
    return res


# ---------------------------------------------------------------- E5
def e5_actor_restart():
    db = str(Path(tempfile.mkdtemp()) / "o.db")
    origin = Origin.remote(db)
    edge = Edge.options(max_restarts=1).remote("edge-a", origin, None, 2.0)
    ray.get(origin.put.remote("k", b"v", 60, 60))
    ray.get(edge.get.remote("k"))
    before = ray.get(edge.get.remote("k"))
    ray.kill(edge, no_restart=False)             # Ray debe reiniciarlo
    t0, recovered, err = time.perf_counter(), None, None
    from ray.exceptions import RayActorError
    for _ in range(200):
        try:
            recovered = ray.get(edge.get.remote("k"), timeout=5)
            break
        except RayActorError as exc:
            err = type(exc).__name__
            time.sleep(0.1)
    res = {"antes_del_kill": before.x_cache,
           "primer_error_visto": err,
           "tras_reinicio": recovered.x_cache if recovered else None,
           "tiempo_hasta_responder_s": round(time.perf_counter() - t0, 2),
           "cached_keys_tras_reinicio": ray.get(edge.metrics.remote())["cached_keys"],
           "origin_get_200_total": ray.get(origin.metrics.remote())["get_200"]}
    teardown(origin, edge)
    return res


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    ray.init(include_dashboard=False, logging_level="ERROR", num_cpus=6)
    summary = {}
    try:
        for name, fn in (("E1_crash_borde_bajo_carga", e1_crash_under_load),
                         ("E2_particion_borde_origen", e2_partition),
                         ("E3_single_flight", e3_singleflight),
                         ("E4_borde_lento_no_muerto", e4_slow_edge),
                         ("E5_reinicio_de_actor", e5_actor_restart)):
            print(f"== {name}", flush=True)
            summary[name] = fn()
            print(json.dumps(summary[name], indent=2, ensure_ascii=False), flush=True)
    finally:
        ray.shutdown()
    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")


if __name__ == "__main__":
    main()

"""Cliente de línea de comandos del mini-CDN.

    python -m client.cli                      # smoke: recorrido completo con failover (cluster local)
    python -m client.cli repl                 # consola interactiva sobre un cluster local
    python -m client.cli load --requests 2000 # generador de carga Zipf (cluster local)

    # contra un cluster ya levantado (Docker): --address host:puerto o RAY_HEAD
    python -m client.cli --address origin:6379 get obj-1
    python -m client.cli --address origin:6379 put obj-1 hola --ttl 10
    python -m client.cli --address origin:6379 delete obj-1
    python -m client.cli --address origin:6379 metrics
    python -m client.cli --address origin:6379 smoke

Prueba de humo: recorrido cliente -> router -> borde -> origen, y failover.

En local crea el cluster, los tres actores, y borra data/origin.db:

    python -m client.cli

Dentro de Docker los actores ya viven en sus contenedores. El cliente se une
al cluster y los usa. La imagen del cliente define RAY_HEAD=origin:6379.

    python -m client.cli --address origin:6379
"""
import argparse
import json
import logging
import os
import time
from pathlib import Path

import ray
from ray.exceptions import RayActorError

from edge.edge_actor import Edge
from origin.origin_actor import Origin
from router.router_actor import Router


def _scenario(origin, edges: dict, router) -> int:
    """edges: {edge_id: handle}. Recorrido cliente -> router -> borde -> origen."""
    print("health", ray.get(origin.health.remote()))
    for eid, handle in edges.items():
        print("edge", ray.get(handle.health.remote()))
    print("router", ray.get(router.health.remote()))

    # evidencia de ejecución distribuida: cada actor vive en su propio proceso
    pids = {"driver": os.getpid(),
            "origin": ray.get(origin.metrics.remote())["pid"],
            "router": ray.get(router.metrics.remote())["pid"]}
    for eid, handle in edges.items():
        pids[eid] = ray.get(handle.metrics.remote())["pid"]
    print("procesos (pid)", pids)
    if len(set(pids.values())) != len(pids):
        print("FALLÓ: dos nodos comparten proceso")
        return 1

    first = ray.get(origin.put.remote("obj-1", b"hola", 10, 30))
    print("put", first)
    fetched = ray.get(origin.get.remote("obj-1"))
    print("get", fetched.status, fetched.version, fetched.etag, fetched.body)
    revalidated = ray.get(origin.get.remote("obj-1", fetched.etag))
    print("get-etag", revalidated.status, revalidated.version)
    second = ray.get(origin.put.remote("obj-1", b"adios", 10, 30))
    print("put", second)
    log = ray.get(origin.changes.remote(0))
    print("changes", [(c.seq, c.key, c.version, c.deleted) for c in log["entries"]])

    # --- camino de lectura del cliente: solo por el router ---
    r1 = ray.get(router.get.remote("obj-1"), timeout=30)
    r2 = ray.get(router.get.remote("obj-1"), timeout=30)
    print("router.get #1", r1.status, r1.x_cache, r1.edge_id, r1.version, r1.body)
    print("router.get #2", r2.status, r2.x_cache, r2.edge_id, r2.version, r2.body)
    miss404 = ray.get(router.get.remote("no-existe"), timeout=30)
    print("router.get inexistente", miss404.status)
    if (r1.status, r1.x_cache, r1.body) != (200, "MISS", b"adios"):
        return 1
    if (r2.status, r2.x_cache, r2.edge_id) != (200, "HIT", r1.edge_id) or miss404.status != 404:
        return 1

    # --- fallo: se mata el borde que sirvió la clave ---
    victim = r1.edge_id
    ray.kill(edges[victim], no_restart=True)
    # kill vuelve enseguida; la siguiente llamada puede alcanzar al actor
    # todavía vivo. Se reintenta hasta ver RayActorError.
    killed = False
    for _ in range(30):
        try:
            ray.get(edges[victim].health.remote(), timeout=2)
        except RayActorError:
            killed = True
            break
        time.sleep(0.1)
    if not killed:
        print("kill FALLÓ: el borde siguió respondiendo")
        return 1
    print(f"kill {victim} -> RayActorError")

    still = ray.get(origin.get.remote("obj-1"))
    router_ok = ray.get(router.health.remote())
    print("origen tras el kill", still.status, still.version, still.body)
    print("router tras el kill", router_ok)
    if still.version != 2 or still.body != b"adios" or router_ok["status"] != "ok":
        return 1
    if first["version"] != 1 or second["version"] != 2 or revalidated.status != 304:
        return 1

    after = ray.get(router.get.remote("obj-1"), timeout=30)
    print("router.get tras el kill", after.status, after.x_cache, after.edge_id)
    if len(edges) > 1:
        if after.status != 200 or after.edge_id == victim or after.body != b"adios":
            print("FALLÓ: no hubo failover a otro borde")
            return 1
        print("failover ok:", victim, "->", after.edge_id)
    else:
        if after.status != 503:
            print("FALLÓ: con un solo borde se esperaba 503")
            return 1
        print("sin otro borde: 503, como corresponde")
    print("router metrics", ray.get(router.metrics.remote()))
    print("dias 1 a 5: ok")
    return 0


REPL_HELP = """comandos:
  put KEY VALOR [ttl] [max_stale]   publica un objeto
  get KEY                           lee a través del router
  delete KEY                        borra (tombstone)
  metrics                           contadores del router y del origen
  edges                             bordes y su estado de caché
  kill EDGE                         mata el actor de un borde
  isolate EDGE | heal EDGE          aísla / reconecta un borde del origen
  help | quit"""


def _show(r) -> str:
    if r.status != 200:
        return f"{r.status} {r.stale_reason}".strip()
    return f"200 {r.x_cache:<11} {r.edge_id} v{r.version} edad={r.age:.1f}s {r.body!r}"


def _repl(client) -> int:
    print(f"cluster local con bordes {client.cluster.edge_ids}\n{REPL_HELP}")
    while True:
        try:
            line = input("cdn> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            return 0
        if not line:
            continue
        cmd, *a = line.split()
        try:
            if cmd in ("quit", "exit"):
                return 0
            elif cmd == "help":
                print(REPL_HELP)
            elif cmd == "put" and len(a) >= 2:
                ttl = float(a[2]) if len(a) > 2 else 10
                ms = float(a[3]) if len(a) > 3 else 30
                print(client.put(a[0], a[1], ttl, ms))
            elif cmd == "get" and a:
                print(_show(client.get(a[0])))
            elif cmd == "delete" and a:
                print(client.delete(a[0]))
            elif cmd == "metrics":
                print(json.dumps(client.metrics(), indent=2))
            elif cmd == "edges":
                for e in client.cluster.edge_ids:
                    try:
                        m = client.cluster.edge_metrics(e)
                        print(e, {k: m[k] for k in ("hit", "miss", "revalidated", "stale", "origin_calls", "blocked", "cached_keys")})
                    except Exception as exc:
                        print(e, "no responde:", type(exc).__name__)
            elif cmd == "kill" and a:
                client.cluster.kill_edge(a[0]); print(f"{a[0]} muerto")
            elif cmd == "isolate" and a:
                client.cluster.isolate_edge(a[0]); print(f"{a[0]} aislado del origen")
            elif cmd == "heal" and a:
                client.cluster.heal_edge(a[0]); print(f"{a[0]} reconectado")
            else:
                print("comando no reconocido; escribe help")
        except Exception as exc:  # la consola no debe morir por un error de uso
            print(f"error: {type(exc).__name__}: {exc}")


def _smoke_local() -> int:
    db = Path("data/origin.db")
    if db.exists():
        db.unlink()
    ray.init(include_dashboard=False, logging_level=logging.ERROR)
    try:
        origin = Origin.options(name="origin").remote(str(db))
        edges = {e: Edge.options(name=e).remote(e, origin) for e in ("edge-a", "edge-b")}
        for e, h in edges.items():
            ray.get(origin.register.remote(e, h))
        router = Router.options(name="router").remote(edges)
        return _scenario(origin, edges, router)
    finally:
        ray.shutdown()


def _smoke_cluster(address: str, edge_id: str) -> int:
    from common.ray_node import init_driver, start_worker, wait_actor

    start_worker(address, quiet=True)
    try:
        init_driver()
        origin = wait_actor("origin")
        edges = {edge_id: wait_actor(edge_id)}
        for extra in ("edge-a", "edge-b"):  # otros bordes, si existen
            if extra not in edges:
                try:
                    edges[extra] = wait_actor(extra, attempts=2)
                except SystemExit:
                    pass
        return _scenario(origin, edges, wait_actor("router"))
    finally:
        if ray.is_initialized():
            ray.shutdown()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m client.cli", description="Cliente del mini-CDN")
    parser.add_argument("--address", default=os.environ.get("RAY_HEAD", ""),
                        help="host:puerto del head. Sin él, los comandos que lo permiten usan un cluster local")
    parser.add_argument("--edge-id", default=os.environ.get("EDGE_ID", "edge-a"))
    sub = parser.add_subparsers(dest="cmd")
    sub.add_parser("smoke", help="recorrido completo con failover (por defecto)")
    sub.add_parser("repl", help="consola interactiva sobre un cluster local")
    g = sub.add_parser("get"); g.add_argument("key")
    p = sub.add_parser("put"); p.add_argument("key"); p.add_argument("value")
    p.add_argument("--ttl", type=float, default=10); p.add_argument("--max-stale", type=float, default=30)
    d = sub.add_parser("delete"); d.add_argument("key")
    sub.add_parser("metrics")
    l = sub.add_parser("load", help="generador de carga Zipf")
    l.add_argument("--requests", type=int, default=1000)
    l.add_argument("--keys", type=int, default=100)
    l.add_argument("--concurrency", type=int, default=4)
    l.add_argument("--zipf", type=float, default=1.1)
    l.add_argument("--write-ratio", type=float, default=0.02)
    l.add_argument("--ttl", type=float, default=5)
    l.add_argument("--max-stale", type=float, default=10)
    l.add_argument("--edges", type=int, default=2, help="bordes del cluster local")
    l.add_argument("--seed", type=int, default=42)
    l.add_argument("--out", default="experiments/results/load.csv")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(name)s %(levelname)s %(message)s")
    cmd = args.cmd or "smoke"

    if cmd == "smoke":
        return _smoke_cluster(args.address, args.edge_id) if args.address else _smoke_local()

    from client.api import CdnClient

    if cmd in ("repl", "load") or (cmd in ("get", "put", "delete", "metrics") and not args.address):
        if cmd in ("get", "put", "delete", "metrics"):
            raise SystemExit(f"'{cmd}' necesita un cluster en marcha: usa --address host:puerto "
                             "(o RAY_HEAD). Para probar en este equipo usa 'repl' o 'load'.")
        n = getattr(args, "edges", 2)
        client = CdnClient.local(n_edges=n)
    else:
        client = CdnClient.connect(args.address)

    with client:
        if cmd == "repl":
            return _repl(client)
        if cmd == "load":
            from client import loadgen
            summary = loadgen.run(client, args.requests, args.keys, args.concurrency, args.zipf,
                                  args.write_ratio, args.ttl, args.max_stale, args.seed, args.out)
            print(json.dumps(summary, indent=2, ensure_ascii=False))
            print(f"detalle por operación: {args.out}")
            return 0
        if cmd == "get":
            r = client.get(args.key)
            print(_show(r))
            return 0 if r.status == 200 else 1
        if cmd == "put":
            print(client.put(args.key, args.value, args.ttl, args.max_stale))
            return 0
        if cmd == "delete":
            res = client.delete(args.key)
            print(res)
            return 0 if res.get("status") != 404 else 1
        if cmd == "metrics":
            print(json.dumps(client.metrics(), indent=2))
            return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

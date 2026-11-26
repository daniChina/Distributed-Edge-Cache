"""Prueba de humo de los días 1 y 2.

En local crea el cluster, los tres actores, y borra data/origin.db:

    python -m client.cli

Dentro de Docker los actores ya viven en sus contenedores. El cliente se une
al cluster y los usa. La imagen del cliente define RAY_HEAD=origin:6379.

    python -m client.cli --address origin:6379
"""
import argparse
import logging
import os
import time
from pathlib import Path

import ray
from ray.exceptions import RayActorError

from edge.edge_actor import Edge
from origin.origin_actor import Origin
from router.router_actor import Router


def _scenario(origin, edge, router, edge_id: str = "edge-a") -> int:
    print("health", ray.get(origin.health.remote()))
    print("edge", ray.get(edge.health.remote()))
    print("router", ray.get(router.health.remote()))

    first = ray.get(origin.put.remote("obj-1", b"hola", 10, 30))
    print("put", first)
    fetched = ray.get(origin.get.remote("obj-1"))
    print("get", fetched.status, fetched.version, fetched.etag, fetched.body)
    revalidated = ray.get(origin.get.remote("obj-1", fetched.etag))
    print("get-etag", revalidated.status, revalidated.version)

    second = ray.get(origin.put.remote("obj-1", b"adios", 10, 30))
    print("put", second)
    registered = ray.get(origin.register.remote(edge_id, edge))
    print("register", registered)
    log = ray.get(origin.changes.remote(0))
    print("changes", [(c.seq, c.key, c.version, c.deleted) for c in log["entries"]])

    ray.kill(edge, no_restart=True)
    # kill vuelve enseguida; la siguiente llamada puede alcanzar al actor
    # todavía vivo. Se reintenta hasta ver RayActorError.
    killed = False
    for _ in range(30):
        try:
            ray.get(edge.health.remote(), timeout=2)
        except RayActorError:
            killed = True
            break
        time.sleep(0.1)
    if not killed:
        print("kill FALLÓ: el borde siguió respondiendo")
        return 1
    print(f"kill {edge_id} -> RayActorError")

    still = ray.get(origin.get.remote("obj-1"))
    router_ok = ray.get(router.health.remote())
    print("origen tras el kill", still.status, still.version, still.body)
    print("router tras el kill", router_ok)
    if still.version != 2 or still.body != b"adios" or router_ok["status"] != "ok":
        return 1
    if first["version"] != 1 or second["version"] != 2 or revalidated.status != 304:
        return 1
    print("dias 1 y 2: ok")
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Humo de los días 1 y 2 en Ray")
    parser.add_argument("--db", default="data/origin.db")
    parser.add_argument(
        "--address",
        default=os.environ.get("RAY_HEAD", ""),
        help="host:puerto del head. Si se indica, no crea actores: usa los del cluster",
    )
    parser.add_argument("--edge-id", default=os.environ.get("EDGE_ID", "edge-a"))
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(name)s %(levelname)s %(message)s")

    if Origin is None:
        raise SystemExit("Ray no está instalado. Instala el requirements.txt de la raíz.")

    if args.address:
        from common.ray_node import init_driver, start_worker, wait_actor

        start_worker(args.address, quiet=True)
        try:
            init_driver()
            origin = wait_actor("origin")
            edge = wait_actor(args.edge_id)
            router = wait_actor("router")
            return _scenario(origin, edge, router, args.edge_id)
        finally:
            if ray.is_initialized():
                ray.shutdown()

    db = Path(args.db)
    if db.exists():
        db.unlink()

    ray.init(include_dashboard=False, logging_level=logging.ERROR)
    try:
        origin = Origin.options(name="origin").remote(str(db))
        edge = Edge.options(name="edge-a").remote("edge-a")
        router = Router.options(name="router").remote()
        return _scenario(origin, edge, router)
    finally:
        ray.shutdown()


if __name__ == "__main__":
    raise SystemExit(main())

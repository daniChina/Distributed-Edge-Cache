"""Proceso del contenedor router: se une al cluster y crea el actor Router."""
import os

from common.ray_node import (
    init_driver,
    mark_ready,
    resource_name,
    serve_until_stopped,
    spawn,
    start_worker,
    wait_actor,
)
from router.router_actor import Router


def main() -> None:
    head = os.environ.get("RAY_HEAD", "origin:6379").strip()
    resource = resource_name("router")
    start_worker(head, resource)
    init_driver()
    # EDGES="edge-a,edge-b": bordes que el router conoce al arrancar.
    # El router NO recibe el handle del origen.
    ids = [e.strip() for e in os.environ.get("EDGES", "edge-a").split(",") if e.strip()]
    edges = {e: wait_actor(e) for e in ids}
    policy = os.environ.get("ROUTER_POLICY", "rendezvous")
    health = spawn(Router, "router", resource, edges, policy)
    mark_ready("router", health)
    serve_until_stopped()


if __name__ == "__main__":
    main()

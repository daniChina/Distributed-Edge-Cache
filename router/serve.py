"""Proceso del contenedor router: se une al cluster y crea el actor Router."""
import os

from common.ray_node import (
    init_driver,
    mark_ready,
    resource_name,
    serve_until_stopped,
    spawn,
    start_worker,
)
from router.router_actor import Router


def main() -> None:
    head = os.environ.get("RAY_HEAD", "origin:6379").strip()
    resource = resource_name("router")
    start_worker(head, resource)
    init_driver()
    health = spawn(Router, "router", resource)
    mark_ready("router", health)
    serve_until_stopped()


if __name__ == "__main__":
    main()

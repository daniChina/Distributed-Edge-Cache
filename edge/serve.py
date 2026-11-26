"""Proceso del contenedor borde: se une al cluster y crea su actor Edge."""
import os

from common.ray_node import (
    init_driver,
    mark_ready,
    resource_name,
    serve_until_stopped,
    spawn,
    start_worker,
)
from edge.edge_actor import Edge


def main() -> None:
    edge_id = os.environ.get("EDGE_ID", "edge-a").strip()
    head = os.environ.get("RAY_HEAD", "origin:6379").strip()
    resource = resource_name(edge_id)
    start_worker(head, resource)
    init_driver()
    health = spawn(Edge, edge_id, resource, edge_id)
    mark_ready(edge_id, health)
    serve_until_stopped()


if __name__ == "__main__":
    main()

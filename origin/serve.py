"""Proceso del contenedor origen: head del cluster y actor Origin."""
import os
from pathlib import Path

from common.ray_node import (
    NAMESPACE,
    init_driver,
    mark_ready,
    resource_name,
    serve_until_stopped,
    spawn,
    start_head,
)
from origin.origin_actor import Origin


def main() -> None:
    db = os.environ.get("DB_PATH", "/data/origin.db")
    path = Path(db)
    path.parent.mkdir(parents=True, exist_ok=True)
    if os.environ.get("RESET_DB", "1") == "1" and path.exists():
        path.unlink()

    resource = resource_name("origin")
    start_head(resource)
    init_driver()
    health = spawn(Origin, "origin", resource, db)
    mark_ready("origin", health)
    print(f"namespace {NAMESPACE}", flush=True)
    serve_until_stopped()


if __name__ == "__main__":
    main()

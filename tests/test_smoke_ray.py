"""Día 1: tres actores con nombre. Matar uno no tumba a los otros dos."""
import time
from pathlib import Path

import pytest

ray = pytest.importorskip("ray")


def _wait_until_dead(handle):
    """ray.kill vuelve antes de que el proceso muera. Hay que insistir."""
    from ray.exceptions import RayActorError

    for _ in range(30):
        try:
            ray.get(handle.health.remote(), timeout=2)
        except RayActorError:
            return
        time.sleep(0.1)
    raise AssertionError("el actor seguía respondiendo después de ray.kill")


@pytest.fixture
def cluster():
    ray.init(include_dashboard=False, logging_level="ERROR", num_cpus=2)
    yield
    ray.shutdown()


def test_kill_one_actor_leaves_the_others(cluster, tmp_path):
    from edge.edge_actor import Edge
    from origin.origin_actor import Origin
    from router.router_actor import Router

    db = str(Path(tmp_path) / "o.db")
    origin = Origin.options(name="origin").remote(db)
    edge = Edge.options(name="edge-a").remote("edge-a")
    router = Router.options(name="router").remote()

    assert ray.get(origin.health.remote())["service"] == "origin"
    assert ray.get(edge.health.remote())["id"] == "edge-a"
    assert ray.get(router.health.remote())["service"] == "router"

    put = ray.get(origin.put.remote("k", b"v", 10, 30))
    assert put["version"] == 1
    got = ray.get(origin.get.remote("k"))
    assert got.status == 200 and got.body == b"v"
    assert ray.get(origin.get.remote("k", got.etag)).status == 304

    ray.kill(edge, no_restart=True)
    _wait_until_dead(edge)

    again = ray.get(origin.put.remote("k", b"v2", 10, 30))
    assert again["version"] == 2
    assert ray.get(router.health.remote())["status"] == "ok"
    assert ray.get(ray.get_actor("origin").health.remote())["status"] == "ok"

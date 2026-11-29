"""Borde y router con actores reales de Ray (2 CPUs, procesos distintos)."""
import asyncio
import time

import pytest

ray = pytest.importorskip("ray")


@pytest.fixture(scope="module")
def cluster():
    ray.init(include_dashboard=False, logging_level="ERROR", num_cpus=4)
    yield
    ray.shutdown()


@pytest.fixture
def world(cluster, tmp_path):
    from edge.edge_actor import Edge
    from origin.origin_actor import Origin
    from router.router_actor import Router

    origin = Origin.remote(str(tmp_path / "o.db"))
    edges = {e: Edge.remote(e, origin, None, 1.0) for e in ("edge-a", "edge-b")}
    router = Router.remote(edges, "rendezvous", 3.0, 30.0)
    yield origin, edges, router
    for h in [origin, router, *edges.values()]:
        ray.kill(h)


def test_miss_then_hit(world):
    origin, edges, _ = world
    ray.get(origin.put.remote("k", b"v1", 10, 30))
    a = ray.get(edges["edge-a"].get.remote("k"))
    b = ray.get(edges["edge-a"].get.remote("k"))
    assert (a.status, a.x_cache, a.body) == (200, "MISS", b"v1")
    assert (b.status, b.x_cache) == (200, "HIT")
    assert ray.get(origin.metrics.remote())["get_200"] == 1


def test_expired_copy_is_revalidated_with_304_then_sees_new_version(world):
    origin, edges, _ = world
    e = edges["edge-a"]
    ray.get(origin.put.remote("k", b"v1", 1, 30))
    ray.get(e.get.remote("k"))
    time.sleep(1.2)
    r = ray.get(e.get.remote("k"))
    assert (r.x_cache, r.version) == ("REVALIDATED", 1)
    assert ray.get(origin.metrics.remote())["get_304"] == 1
    ray.get(origin.put.remote("k", b"v2", 1, 30))
    time.sleep(1.2)
    r = ray.get(e.get.remote("k"))
    assert (r.x_cache, r.version, r.body) == ("REVALIDATED", 2, b"v2")


def test_delete_gives_404_after_expiry(world):
    origin, edges, _ = world
    e = edges["edge-a"]
    ray.get(origin.put.remote("k", b"v", 1, 30))
    assert ray.get(e.get.remote("k")).status == 200
    ray.get(origin.delete.remote("k"))
    time.sleep(1.2)
    assert ray.get(e.get.remote("k")).status == 404


def test_stale_when_origin_partitioned_then_503_after_max_stale(world):
    origin, edges, _ = world
    e = edges["edge-a"]
    ray.get(origin.put.remote("k", b"v", 1, 2))  # ttl 1 s, max_stale 2 s
    ray.get(e.get.remote("k"))
    ray.get(e.set_blocked.remote(["origin"]))
    time.sleep(1.2)
    r = ray.get(e.get.remote("k"))
    assert (r.status, r.x_cache) == (200, "STALE")
    assert "origin_unreachable" in r.stale_reason
    time.sleep(2.2)  # fuera de ttl + max_stale
    assert ray.get(e.get.remote("k")).status == 503
    ray.get(e.set_blocked.remote([]))  # heal
    assert ray.get(e.get.remote("k")).x_cache == "REVALIDATED"


def test_cold_key_with_origin_down_is_503(world):
    _, edges, _ = world
    e = edges["edge-b"]
    ray.get(e.set_blocked.remote(["origin"]))
    assert ray.get(e.get.remote("nunca-visto")).status == 503


def test_single_flight_one_origin_call_for_concurrent_cold_gets(cluster, tmp_path):
    """Origen lento: las 30 peticiones llegan mientras la primera sigue en vuelo."""
    import time as _t

    from edge.edge_actor import Edge
    from origin.origin_actor import OriginService

    class SlowOrigin(OriginService):
        def get(self, key, if_none_match=None):
            _t.sleep(0.4)
            return super().get(key, if_none_match)

    origin = ray.remote(SlowOrigin).remote(str(tmp_path / "slow.db"))
    edge = Edge.remote("edge-a", origin, None, 3.0)
    ray.get(origin.put.remote("hot", b"x", 10, 30))
    out = ray.get([edge.get.remote("hot") for _ in range(30)])
    assert all(r.status == 200 for r in out)
    m = ray.get(edge.metrics.remote())
    assert m["origin_calls"] == 1
    assert m["coalesced"] >= 20
    assert ray.get(origin.metrics.remote())["get_200"] == 1
    ray.kill(origin); ray.kill(edge)


def test_router_never_touches_origin_and_is_sticky(world):
    origin, edges, router = world
    ray.get(origin.put.remote("k", b"v", 10, 30))
    a = ray.get(router.get.remote("k"))
    b = ray.get(router.get.remote("k"))
    assert a.edge_id == b.edge_id
    assert (a.x_cache, b.x_cache) == ("MISS", "HIT")


def test_router_failover_when_edge_killed(world):
    origin, edges, router = world
    ray.get(origin.put.remote("k", b"v", 10, 30))
    first = ray.get(router.get.remote("k"))
    ray.kill(edges[first.edge_id], no_restart=True)
    time.sleep(0.5)
    second = ray.get(router.get.remote("k"))
    assert second.status == 200 and second.edge_id != first.edge_id
    m = ray.get(router.metrics.remote())
    assert first.edge_id in m["down"] and m["failovers"] >= 1


def test_router_503_when_all_edges_dead(world):
    origin, edges, router = world
    ray.get(origin.put.remote("k", b"v", 10, 30))
    for h in edges.values():
        ray.kill(h, no_restart=True)
    time.sleep(0.5)
    assert ray.get(router.get.remote("k")).status == 503

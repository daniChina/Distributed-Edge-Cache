"""Cliente: el contrato visible sin Ray, y el generador de carga."""
import time

import pytest

ray = pytest.importorskip("ray")

from client import loadgen
from client.api import CdnClient, Result


@pytest.fixture
def cdn():
    c = CdnClient.local(n_edges=2, origin_timeout=1.0, cooldown=30.0)
    yield c
    c.close()


def test_put_get_delete_round_trip(cdn):
    put = cdn.put("k", "hola", ttl=1, max_stale=5)
    assert put["version"] == 1
    r1, r2 = cdn.get("k"), cdn.get("k")
    assert isinstance(r1, Result) and r1.ok
    assert (r1.x_cache, r1.body, r1.version) == ("MISS", b"hola", 1)
    assert (r2.x_cache, r2.edge_id) == ("HIT", r1.edge_id)
    assert cdn.put("k", b"v2", ttl=1, max_stale=5)["version"] == 2
    cdn.delete("k")
    time.sleep(1.2)                      # caduca el TTL del borde
    assert cdn.get("k").status == 404


def test_missing_key_is_404(cdn):
    assert cdn.get("no-existe").status == 404
    assert cdn.delete("no-existe")["status"] == 404


def test_result_exposes_no_ray_objects(cdn):
    cdn.put("k", "x")
    r = cdn.get("k")
    for value in vars(r).values():
        assert not type(value).__module__.startswith("ray")


def test_failover_is_invisible_to_the_client(cdn):
    cdn.put("k", "x", ttl=30, max_stale=30)
    first = cdn.get("k")
    cdn.cluster.kill_edge(first.edge_id)
    second = cdn.get("k")
    assert second.ok and second.edge_id != first.edge_id


def test_all_edges_down_returns_503_not_exception(cdn):
    cdn.put("k", "x")
    for e in cdn.cluster.edge_ids:
        cdn.cluster.kill_edge(e)
    r = cdn.get("k")
    assert r.status == 503 and not r.ok


def test_metrics_shape(cdn):
    cdn.put("k", "x")
    cdn.get("k")
    m = cdn.metrics()
    assert m["router"]["requests"] == 1 and m["origin"]["put"] == 1


def test_connect_requires_address(monkeypatch):
    monkeypatch.delenv("RAY_HEAD", raising=False)
    with pytest.raises(ValueError):
        CdnClient.connect()


def test_zipf_is_skewed_and_percentile_works():
    w = loadgen.zipf_weights(10, 1.1)
    assert w[0] > w[1] > w[-1]
    assert loadgen.percentile([1, 2, 3, 4, 5], 50) == 3
    assert loadgen.percentile([], 95) == 0.0


def test_loadgen_run_writes_csv_and_summary(cdn, tmp_path):
    out = tmp_path / "load.csv"
    s = loadgen.run(cdn, requests=200, keys=20, concurrency=4, write_ratio=0.05,
                    ttl=30, max_stale=30, seed=1, out_csv=out)
    assert s["reads"] + s["writes"] == 200
    assert s["errors_503"] == 0
    assert 0.5 < s["hit_ratio"] <= 1.0
    assert out.read_text().splitlines()[0].startswith("i,t_s,op,key")
    assert len(out.read_text().splitlines()) == 201


def test_loadgen_is_reproducible_with_seed(cdn):
    kw = dict(requests=60, keys=10, concurrency=1, write_ratio=0.1, ttl=30, max_stale=30, seed=7)
    a = loadgen.run(cdn, **kw)
    b = loadgen.run(cdn, **kw)
    assert (a["reads"], a["writes"]) == (b["reads"], b["writes"])

"""Día 2 sobre OriginService, sin levantar Ray."""
from common.messages import Change
from origin.origin_actor import OriginService


def test_version_etag_and_conditional_get(tmp_path):
    origin = OriginService(str(tmp_path / "o.db"))
    first = origin.put("a", b"hola")
    second = origin.put("a", b"hola-2")
    assert first["version"] == 1
    assert second["version"] == 2

    fresh = origin.get("a")
    assert fresh.status == 200
    assert fresh.body == b"hola-2"
    assert fresh.version == 2
    assert fresh.ttl == 10
    assert fresh.max_stale == 30

    same = origin.get("a", fresh.etag)
    assert same.status == 304
    assert same.body == b""
    assert same.etag == fresh.etag
    assert same.version == 2

    stale = origin.get("a", '"1-no-es-el-etag"')
    assert stale.status == 200
    assert origin.metrics()["get_200"] == 2
    assert origin.metrics()["get_304"] == 1


def test_missing_and_tombstone_are_404_and_the_log_is_ordered(tmp_path):
    origin = OriginService(str(tmp_path / "o.db"))
    assert origin.get("no-existe").status == 404
    assert origin.get("no-existe").version == 0

    origin.put("a", b"hola", ttl=5, max_stale=15)
    origin.delete("a")
    gone = origin.get("a")
    assert gone.status == 404
    assert gone.version == 2
    assert origin.delete("a") == {"status": 404}

    page = origin.changes(0)
    assert [(c.seq, c.version, c.deleted) for c in page["entries"]] == [
        (1, 1, False),
        (2, 2, True),
    ]
    assert all(isinstance(c, Change) for c in page["entries"])
    assert page["full_resync"] is False


def test_register_stores_the_handle_and_returns_last_seq(tmp_path):
    origin = OriginService(str(tmp_path / "o.db"))
    origin.put("a", b"hola")
    registered = origin.register("edge-a", handle="handle-falso")
    assert registered == {"ok": True, "last_seq": 1}
    assert origin.metrics()["edges"] == ["edge-a"]
    origin.set_blocked(["edge-a"])
    assert origin.metrics()["blocked"] == ["edge-a"]


def test_put_rejects_a_str_body(tmp_path):
    origin = OriginService(str(tmp_path / "o.db"))
    try:
        origin.put("a", "hola")  # type: ignore[arg-type]
    except TypeError:
        return
    raise AssertionError("un str no es un cuerpo")

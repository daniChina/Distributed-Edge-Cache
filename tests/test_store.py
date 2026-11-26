"""Pruebas del almacén, sin Ray. El día 2 exige versión, ETag y orden del log."""
import hashlib

from origin.store import Store, make_etag


def test_put_increments_version_and_etag_matches_body(tmp_path):
    store = Store(str(tmp_path / "o.db"))
    v1, s1 = store.put("a", b"hola", "text/plain", 10, 30)
    v2, s2 = store.put("a", b"adios", "text/plain", 10, 30)
    assert (v1, s1) == (1, 1)
    assert (v2, s2) == (2, 2)
    obj = store.get("a")
    assert obj["body"] == b"adios"
    digest = hashlib.sha256(b"adios").hexdigest()[:16]
    assert make_etag(2, b"adios") == f'"2-{digest}"'


def test_delete_is_a_new_version_and_a_second_delete_is_rejected(tmp_path):
    store = Store(str(tmp_path / "o.db"))
    store.put("a", b"hola", "text/plain", 10, 30)
    version, seq = store.delete("a")
    assert (version, seq) == (2, 2)
    assert store.get("a")["deleted"] == 1
    assert store.delete("a") is None
    assert store.delete("no-existe") is None


def test_changes_keep_order_and_report_truncation(tmp_path):
    store = Store(str(tmp_path / "o.db"), log_retention=2)
    store.put("a", b"1", "text/plain", 10, 30)
    store.put("b", b"2", "text/plain", 10, 30)
    store.put("c", b"3", "text/plain", 10, 30)

    lost = store.changes(0)
    assert lost["full_resync"] is True
    assert lost["entries"] == []
    assert lost["min_seq"] == 2

    page = store.changes(1)
    assert page["full_resync"] is False
    assert [(e["seq"], e["key"], e["version"]) for e in page["entries"]] == [
        (2, "b", 1),
        (3, "c", 1),
    ]

from store import Store, make_etag


def new_store(tmp_path, retention=10000):
    return Store(str(tmp_path / "t.db"), retention)


def test_versions_increment(tmp_path):
    s = new_store(tmp_path)
    assert s.put("k", b"a", "text/plain", 10, 30)[0] == 1
    assert s.put("k", b"b", "text/plain", 10, 30)[0] == 2


def test_etag_changes_with_version_even_if_same_body():
    assert make_etag(1, b"x") != make_etag(2, b"x")


def test_tombstone_is_versioned_and_never_reused(tmp_path):
    s = new_store(tmp_path)
    s.put("k", b"a", "text/plain", 10, 30)
    v, _ = s.delete("k")
    assert v == 2 and s.get("k")["deleted"] == 1
    assert s.delete("k") is None          # ya eliminado
    assert s.put("k", b"c", "text/plain", 10, 30)[0] == 3  # no reinicia versión


def test_changes_log_and_since(tmp_path):
    s = new_store(tmp_path)
    s.put("a", b"1", "t", 10, 30)
    s.put("b", b"1", "t", 10, 30)
    r = s.changes(since=1)
    assert [e["key"] for e in r["entries"]] == ["b"]
    assert r["last_seq"] == 2 and not r["full_resync"]


def test_truncated_log_requires_full_resync(tmp_path):
    s = new_store(tmp_path, retention=2)
    for i in range(5):
        s.put("k", b"x", "t", 10, 30)
    assert s.changes(since=0)["full_resync"] is True
    assert s.changes(since=4)["full_resync"] is False

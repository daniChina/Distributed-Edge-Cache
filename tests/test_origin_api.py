from fastapi.testclient import TestClient
from app import app

c = TestClient(app)
H = {"X-Admin-Token": "dev"}


def test_put_requires_token():
    assert c.put("/objects/x", content=b"v1").status_code == 401


def test_put_get_304_delete_flow():
    r = c.put("/objects/hola?ttl=7", content=b"v1", headers=H)
    assert r.json()["version"] == 1
    g = c.get("/objects/hola")
    assert g.status_code == 200 and g.content == b"v1"
    assert g.headers["X-Version"] == "1" and g.headers["X-TTL"] == "7"
    assert g.headers["Cache-Control"] == "max-age=7"
    etag = g.headers["ETag"]
    assert c.get("/objects/hola", headers={"If-None-Match": etag}).status_code == 304
    assert c.put("/objects/hola", content=b"v2", headers=H).json()["version"] == 2
    assert c.get("/objects/hola", headers={"If-None-Match": etag}).status_code == 200
    assert c.delete("/objects/hola", headers=H).json()["version"] == 3
    g = c.get("/objects/hola")
    assert g.status_code == 404 and g.headers["X-Version"] == "3"


def test_changes_endpoint():
    r = c.get("/changes?since=0").json()
    assert "entries" in r and "last_seq" in r and "min_seq" in r

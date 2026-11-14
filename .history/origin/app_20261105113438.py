"""Origen: fuente de verdad. Fase 1 (sin invalidación push todavía)."""
import logging
import os
from collections import defaultdict

from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from pydantic import BaseModel

from store import Store, make_etag

DB_PATH = os.getenv("DB_PATH", "/data/origin.db")
ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "dev")
DEFAULT_TTL = int(os.getenv("DEFAULT_TTL", "10"))
DEFAULT_MAX_STALE = int(os.getenv("DEFAULT_MAX_STALE", "30"))
LOG_RETENTION = int(os.getenv("LOG_RETENTION", "10000"))

logging.basicConfig(level=logging.INFO,
                    format="origin %(levelname)s %(message)s")
log = logging.getLogger("origin")

store = Store(DB_PATH, LOG_RETENTION)
app = FastAPI(title="origin")
metrics = defaultdict(int)
edges: dict[str, str] = {}  # edge_id -> url (se usará en la fase 9)


def require_admin(token):
    if token != ADMIN_TOKEN:
        raise HTTPException(status_code=401, detail="invalid admin token")


def etag_matches(header: str, etag: str) -> bool:
    cands = [c.strip().removeprefix("W/") for c in header.split(",")]
    return "*" in cands or etag in cands


def notify_edges(key, version, seq, deleted):
    """TODO fase 9: push asíncrono con reintentos a cada borde registrado."""
    log.info("event=change key=%s version=%d seq=%d deleted=%s",
             key, version, seq, deleted)


# ---------------- contenido ----------------
@app.get("/objects/{key}")
def get_object(key: str, if_none_match: str | None = Header(default=None)):
    obj = store.get(key)
    if obj is None or obj["deleted"]:
        metrics["get_404"] += 1
        headers = {"X-Version": str(obj["version"])} if obj else {}
        return Response(status_code=404, headers=headers)
    etag = make_etag(obj["version"], obj["body"])
    headers = {
        "ETag": etag,
        "X-Version": str(obj["version"]),
        "X-TTL": str(obj["ttl"]),
        "X-Max-Stale": str(obj["max_stale"]),
        "Cache-Control": f"max-age={obj['ttl']}",
    }
    if if_none_match and etag_matches(if_none_match, etag):
        metrics["get_304"] += 1
        return Response(status_code=304, headers=headers)
    metrics["get_200"] += 1
    return Response(content=obj["body"], media_type=obj["ctype"], headers=headers)


@app.put("/objects/{key}")
async def put_object(key: str, request: Request,
                     ttl: int = Query(default=DEFAULT_TTL, ge=0),
                     max_stale: int = Query(default=DEFAULT_MAX_STALE, ge=0),
                     x_admin_token: str | None = Header(default=None)):
    require_admin(x_admin_token)
    body = await request.body()
    ctype = request.headers.get("content-type", "application/octet-stream")
    version, seq = store.put(key, body, ctype, ttl, max_stale)
    metrics["put"] += 1
    notify_edges(key, version, seq, False)
    return {"key": key, "version": version, "seq": seq}


@app.delete("/objects/{key}")
def delete_object(key: str, x_admin_token: str | None = Header(default=None)):
    require_admin(x_admin_token)
    res = store.delete(key)
    if res is None:
        raise HTTPException(status_code=404, detail="not found")
    version, seq = res
    metrics["delete"] += 1
    notify_edges(key, version, seq, True)
    return {"key": key, "version": version, "seq": seq, "deleted": True}


# ---------------- anti-entropía y registro ----------------
@app.get("/changes")
def get_changes(since: int = Query(default=0, ge=0),
                limit: int = Query(default=1000, ge=1, le=10000)):
    metrics["changes"] += 1
    return store.changes(since, limit)


class Registration(BaseModel):
    edge_id: str
    url: str


@app.post("/edges/register")
def register_edge(reg: Registration):
    edges[reg.edge_id] = reg.url
    log.info("event=register edge=%s url=%s", reg.edge_id, reg.url)
    # el borde vacío parte del último seq: no tiene nada que invalidar
    return {"ok": True, "last_seq": store.last_seq()}


# ---------------- operación ----------------
@app.get("/health")
def health():
    return {"status": "ok", "service": "origin"}


@app.get("/metrics")
def get_metrics():
    return {**metrics, "last_seq": store.last_seq(), "edges": list(edges)}

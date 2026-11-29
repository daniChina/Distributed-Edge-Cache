"""Origen como actor de Ray.

OriginService es una clase normal: las pruebas de versiones y ETag
la llaman sin cluster. Origin es esa misma clase envuelta con ray.remote.
SQLite se abre dentro del actor; una conexión no se puede enviar con .remote().
"""
import logging
import os
from collections import defaultdict
from pathlib import Path

from common.config import DEFAULT_MAX_STALE, DEFAULT_TTL, LOG_RETENTION
from common.messages import Change, Response
from origin.store import Store, make_etag

log = logging.getLogger("origin")


def etag_matches(header: str, etag: str) -> bool:
    """Misma comparación que el origen HTTP: lista, comodín y ETag débil."""
    cands = [c.strip().removeprefix("W/") for c in header.split(",")]
    return "*" in cands or etag in cands


class OriginService:
    def __init__(self, db_path: str = "data/origin.db", log_retention: int = LOG_RETENTION):
        if db_path != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.store = Store(db_path, log_retention)
        self.edges: dict = {}
        self.blocked: set[str] = set()
        self.metrics_count: dict[str, int] = defaultdict(int)

    def get(self, key: str, if_none_match: str | None = None) -> Response:
        obj = self.store.get(key)
        if obj is None or obj["deleted"]:
            self.metrics_count["get_404"] += 1
            version = int(obj["version"]) if obj else 0
            return Response(status=404, version=version)
        etag = make_etag(obj["version"], obj["body"])
        ttl = float(obj["ttl"])
        max_stale = float(obj["max_stale"])
        if if_none_match and etag_matches(if_none_match, etag):
            self.metrics_count["get_304"] += 1
            return Response(
                status=304,
                version=int(obj["version"]),
                etag=etag,
                ttl=ttl,
                max_stale=max_stale,
            )
        self.metrics_count["get_200"] += 1
        return Response(
            status=200,
            body=bytes(obj["body"]),
            version=int(obj["version"]),
            etag=etag,
            ttl=ttl,
            max_stale=max_stale,
        )

    def put(
        self,
        key: str,
        body: bytes,
        ttl: int = DEFAULT_TTL,
        max_stale: int = DEFAULT_MAX_STALE,
        ctype: str = "application/octet-stream",
    ):
        if not isinstance(body, (bytes, bytearray)):
            raise TypeError("body debe ser bytes")
        version, seq = self.store.put(key, bytes(body), ctype, ttl, max_stale)
        self.metrics_count["put"] += 1
        self._note_change(key, version, seq, deleted=False)
        return {"key": key, "version": version, "seq": seq}

    def delete(self, key: str):
        res = self.store.delete(key)
        if res is None:
            return {"status": 404}
        version, seq = res
        self.metrics_count["delete"] += 1
        self._note_change(key, version, seq, deleted=True)
        return {"key": key, "version": version, "seq": seq, "deleted": True}

    def changes(self, since: int = 0, limit: int = 1000):
        self.metrics_count["changes"] += 1
        raw = self.store.changes(since, limit)
        raw["entries"] = [Change(**entry) for entry in raw["entries"]]
        return raw

    def register(self, edge_id: str, handle):
        """Guarda el handle del borde para el push. El envío es el día 6."""
        self.edges[edge_id] = handle
        log.info("event=register edge=%s", edge_id)
        return {"ok": True, "last_seq": self.store.last_seq()}

    def set_blocked(self, targets):
        """Destinos inalcanzables. Todavía no corta el push: el push no existe."""
        self.blocked = set(targets)
        return sorted(self.blocked)

    def health(self):
        return {"status": "ok", "service": "origin"}

    def metrics(self):
        return {
            **self.metrics_count,
            "pid": os.getpid(),
            "last_seq": self.store.last_seq(),
            "edges": list(self.edges),
            "blocked": sorted(self.blocked),
        }

    def _note_change(self, key, version, seq, deleted):
        log.info(
            "event=change key=%s version=%d seq=%d deleted=%s edges=%d",
            key, version, seq, deleted, len(self.edges),
        )


try:
    import ray

    Origin = ray.remote(OriginService)
except ImportError:  # el almacén y el servicio se prueban sin el cluster
    Origin = None

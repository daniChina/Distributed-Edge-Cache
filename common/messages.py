"""Mensajes entre actores. Sustituyen a las cabeceras y al cuerpo HTTP."""
from dataclasses import dataclass


@dataclass
class Response:
    status: int  # 200, 404, 503, 304 (interno)
    body: bytes = b""
    x_cache: str = ""  # HIT | MISS | REVALIDATED | STALE
    version: int = 0
    etag: str = ""
    age: float = 0.0
    edge_id: str = ""
    stale_reason: str = ""
    ttl: float = 0.0
    max_stale: float = 0.0


@dataclass
class Change:
    seq: int
    key: str
    version: int
    deleted: bool

"""Borde: caché con TTL, revalidación por ETag, single-flight y STALE.

max_concurrency=1000: un actor async sin ese argumento atiende las
peticiones en serie, y el single-flight no se podría probar.

Contrato de get(key) -> Response:
  200 HIT          copia fresca, sin tocar el origen
  200 MISS         sin copia: se trajo del origen
  200 REVALIDATED  copia caducada que el origen confirmó (304) o renovó
  200 STALE        origen inalcanzable y copia dentro de ttl + max_stale
  404              el origen no tiene la clave (o es tombstone)
  503              origen inalcanzable y sin copia utilizable
"""
import asyncio
import os

import ray
from ray.exceptions import RayActorError, RayTaskError

from common.clock import Clock
from common.messages import Response
from common.net import is_blocked
from edge.cache import Cache, Entry
from edge.decide import FRESH, can_fall_back_to_stale, decide
from edge.singleflight import SingleFlight

ORIGIN_TIMEOUT = 2.0


class OriginUnreachable(Exception):
    pass


@ray.remote(max_concurrency=1000)
class Edge:
    def __init__(self, edge_id: str, origin=None, clock=None,
                 origin_timeout: float = ORIGIN_TIMEOUT):
        self.id = edge_id
        self.origin = origin
        self.clock = clock or Clock()
        self.origin_timeout = origin_timeout
        self.cache = Cache()
        self.flight = SingleFlight()
        self.blocked = set()
        self.drop_invalidations = False
        self.state = "CONNECTED"
        self.counters = {"hit": 0, "miss": 0, "revalidated": 0, "stale": 0,
                         "not_found": 0, "unavailable": 0, "origin_calls": 0}

    # ---- lectura -------------------------------------------------------
    async def get(self, key: str) -> Response:
        now = self.clock.now()
        entry = self.cache.get(key)
        verdict = decide(entry, now)

        if verdict == FRESH:
            self.counters["hit"] += 1
            return self._from_entry(entry, "HIT", now)

        # MISS o revalidación: una sola consulta al origen por clave en vuelo
        try:
            return await self.flight.do(key, lambda: self._fetch(key))
        except OriginUnreachable as exc:
            entry = self.cache.get(key)
            now = self.clock.now()
            if can_fall_back_to_stale(entry, now):
                self.counters["stale"] += 1
                resp = self._from_entry(entry, "STALE", now)
                resp.stale_reason = f"origin_unreachable: {exc}"
                return resp
            self.counters["unavailable"] += 1
            return Response(status=503, edge_id=self.id, stale_reason=str(exc))

    async def _fetch(self, key: str) -> Response:
        old = self.cache.get(key)
        etag = old.etag if old is not None else None
        resp = await self._call_origin(key, etag)
        now = self.clock.now()

        if resp.status == 304 and old is not None:
            old.validated = now
            old.ttl, old.max_stale = resp.ttl, resp.max_stale
            self.counters["revalidated"] += 1
            return self._from_entry(old, "REVALIDATED", now)
        if resp.status == 200:
            self.cache.put(key, Entry(resp.body, resp.version, resp.etag, now,
                                      resp.ttl, resp.max_stale))
            kind = "REVALIDATED" if old is not None else "MISS"
            self.counters["revalidated" if old is not None else "miss"] += 1
            return self._from_entry(self.cache.get(key), kind, now)
        # 404 (o 304 sin copia, que no debería ocurrir): la clave ya no existe
        self.cache.drop(key)
        self.counters["not_found"] += 1
        return Response(status=404, version=resp.version, edge_id=self.id)

    async def _call_origin(self, key: str, etag):
        if self.origin is None:
            raise OriginUnreachable("borde sin origen configurado")
        self.counters["origin_calls"] += 1
        # partición simulada: se espera el timeout completo, como en una red real
        if is_blocked(self.blocked, "origin"):
            await asyncio.sleep(self.origin_timeout)
            raise OriginUnreachable("timeout (partición simulada)")
        try:
            return await asyncio.wait_for(self.origin.get.remote(key, etag),
                                          self.origin_timeout)
        except asyncio.TimeoutError:
            raise OriginUnreachable("timeout")
        except (RayActorError, RayTaskError) as exc:
            raise OriginUnreachable(type(exc).__name__)

    def _from_entry(self, entry: Entry, kind: str, now: float) -> Response:
        return Response(status=200, body=entry.body, x_cache=kind,
                        version=entry.version, etag=entry.etag,
                        age=entry.age(now), edge_id=self.id,
                        ttl=entry.ttl, max_stale=entry.max_stale)

    # ---- control -------------------------------------------------------
    async def set_origin(self, origin):
        self.origin = origin
        return True

    async def set_blocked(self, targets):
        self.blocked = set(targets)
        return sorted(self.blocked)

    async def set_fault(self, drop_invalidations: bool = True):
        self.drop_invalidations = bool(drop_invalidations)
        return self.drop_invalidations

    async def health(self):
        return {"id": self.id, "state": self.state}

    async def metrics(self):
        return {
            "id": self.id,
            "pid": os.getpid(),
            "state": self.state,
            "blocked": sorted(self.blocked),
            "drop_invalidations": self.drop_invalidations,
            "cached_keys": self.cache.keys(),
            "coalesced": self.flight.coalesced,
            **self.counters,
        }

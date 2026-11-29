"""Cliente del mini-CDN. Es lo único que un usuario de la CDN necesita importar.

El contrato son operaciones sobre objetos, no sobre actores:

    publicar objeto   -> CdnClient.put(key, body, ttl, max_stale)
    borrar objeto     -> CdnClient.delete(key)
    leer objeto       -> CdnClient.get(key)         (siempre pasa por el router)
    consultar estado  -> CdnClient.metrics()

Ningún método devuelve un ObjectRef ni un handle de actor. Si Ray desaparece,
esta clase se reimplementa sobre otro transporte y el código que la usa no cambia.

Dos formas de obtener un cliente:

    CdnClient.connect("origin:6379")   # se une a un cluster ya levantado (Docker, varios equipos)
    CdnClient.local(n_edges=2)         # levanta todo en este equipo (pruebas, demo, carga)
"""
from __future__ import annotations

import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

import ray
from ray.exceptions import GetTimeoutError, RayActorError, RayTaskError

GET_TIMEOUT = 30.0


@dataclass
class Result:
    """Resultado de una lectura. Equivale a las cabeceras HTTP de una CDN."""
    status: int            # 200, 404 o 503
    body: bytes = b""
    x_cache: str = ""      # HIT | MISS | REVALIDATED | STALE
    version: int = 0
    etag: str = ""
    age: float = 0.0
    edge_id: str = ""
    stale_reason: str = ""

    @property
    def ok(self) -> bool:
        return self.status == 200


def _result(resp) -> Result:
    return Result(status=resp.status, body=resp.body, x_cache=resp.x_cache,
                  version=resp.version, etag=resp.etag, age=resp.age,
                  edge_id=resp.edge_id, stale_reason=resp.stale_reason)


class CdnClient:
    def __init__(self, router, origin, cluster=None, owns_ray: bool = False):
        self._router = router
        self._origin = origin
        self.cluster = cluster        # solo en modo local: permite inyectar fallos
        self._owns_ray = owns_ray

    # ---- construcción ---------------------------------------------------
    @classmethod
    def connect(cls, address: str | None = None) -> "CdnClient":
        """Se une a un cluster existente. `address` = host:puerto del head."""
        from common.ray_node import init_driver, start_worker, wait_actor

        address = address or os.environ.get("RAY_HEAD", "")
        if not address:
            raise ValueError("falta la dirección del cluster (host:puerto) o RAY_HEAD")
        start_worker(address, quiet=True)
        init_driver()
        return cls(wait_actor("router"), wait_actor("origin"), owns_ray=True)

    @classmethod
    def local(cls, n_edges: int = 2, db: str | None = None, origin_timeout: float = 2.0,
              edge_timeout: float = 5.0, cooldown: float = 5.0,
              policy: str = "rendezvous") -> "CdnClient":
        """Levanta origen, bordes y router como actores de un Ray local."""
        from client.local import LocalCluster

        owns = not ray.is_initialized()
        if owns:
            ray.init(include_dashboard=False, logging_level="ERROR")
        db = db or str(Path(tempfile.mkdtemp()) / "origin.db")
        cluster = LocalCluster(n_edges, db, origin_timeout, edge_timeout, cooldown, policy)
        return cls(cluster.router, cluster.origin, cluster=cluster, owns_ray=owns)

    # ---- operaciones del contrato ---------------------------------------
    def get(self, key: str, timeout: float = GET_TIMEOUT) -> Result:
        """Lee un objeto. Nunca lanza por fallos del sistema: devuelve 503."""
        try:
            return _result(ray.get(self._router.get.remote(key), timeout=timeout))
        except GetTimeoutError:
            return Result(status=503, stale_reason="timeout del cliente")
        except (RayActorError, RayTaskError) as exc:
            return Result(status=503, stale_reason=f"router no disponible: {type(exc).__name__}")

    def put(self, key: str, body: bytes | str, ttl: float = 10, max_stale: float = 30,
            content_type: str = "application/octet-stream") -> dict:
        """Publica (o actualiza) un objeto. Devuelve {key, version, seq}."""
        if isinstance(body, str):
            body = body.encode()
        return ray.get(self._origin.put.remote(key, body, ttl, max_stale, content_type))

    def delete(self, key: str) -> dict:
        """Borra un objeto (tombstone). Devuelve {key, version, seq, deleted} o {status: 404}."""
        return ray.get(self._origin.delete.remote(key))

    def metrics(self) -> dict:
        return {"router": ray.get(self._router.metrics.remote()),
                "origin": ray.get(self._origin.metrics.remote())}

    # ---- ciclo de vida --------------------------------------------------
    def close(self) -> None:
        if self._owns_ray and ray.is_initialized():
            ray.shutdown()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

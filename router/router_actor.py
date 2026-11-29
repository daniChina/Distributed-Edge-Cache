"""Router sin handle del origen.

Esa ausencia es la regla de las dos redes: el cliente no llega al origen,
todo el contenido pasa por un borde.

get(key) elige borde con la política (rendezvous por defecto), lo llama con
timeout y, si falla (caído, partido o lento), pasa al siguiente. Un borde que
falla se aparta durante `cooldown` segundos para no pagar el timeout en cada
petición. Si ninguno responde devuelve 503.
"""
import asyncio
import os

import ray
from ray.exceptions import RayActorError, RayTaskError

from common.clock import Clock
from common.messages import Response
from router.policies import RoundRobin, rendezvous


@ray.remote(max_concurrency=1000)
class Router:
    def __init__(self, edges: dict | None = None, policy: str = "rendezvous",
                 edge_timeout: float = 5.0, cooldown: float = 5.0, clock=None):
        self.edges: dict = dict(edges or {})     # edge_id -> handle
        self.edge_ids: list[str] = sorted(self.edges)
        self.policy = policy
        self.rr = RoundRobin()
        self.edge_timeout = edge_timeout
        self.cooldown = cooldown
        self.clock = clock or Clock()
        self.down_until: dict[str, float] = {}
        self.counters = {"requests": 0, "failovers": 0, "unavailable": 0}
        self.served_by: dict[str, int] = {}

    async def add_edge(self, edge_id: str, handle):
        self.edges[edge_id] = handle
        self.edge_ids = sorted(self.edges)
        self.down_until.pop(edge_id, None)
        return list(self.edge_ids)

    async def remove_edge(self, edge_id: str):
        self.edges.pop(edge_id, None)
        self.edge_ids = sorted(self.edges)
        return list(self.edge_ids)

    def _candidates(self, key: str) -> list[str]:
        now = self.clock.now()
        alive = [e for e in self.edge_ids if self.down_until.get(e, 0.0) <= now]
        # si todos están apartados se reintentan todos: mejor probar que rendirse
        pool = alive or list(self.edge_ids)
        if self.policy == "round-robin":
            return self.rr.order(key, pool)
        return rendezvous(key, pool)

    async def get(self, key: str) -> Response:
        self.counters["requests"] += 1
        tried = 0
        for edge_id in self._candidates(key):
            if tried:
                self.counters["failovers"] += 1
            tried += 1
            try:
                resp = await asyncio.wait_for(
                    self.edges[edge_id].get.remote(key), self.edge_timeout)
            except (asyncio.TimeoutError, RayActorError, RayTaskError):
                self.down_until[edge_id] = self.clock.now() + self.cooldown
                continue
            self.served_by[edge_id] = self.served_by.get(edge_id, 0) + 1
            return resp
        self.counters["unavailable"] += 1
        return Response(status=503, stale_reason="ningún borde disponible")

    async def health(self):
        return {"status": "ok", "service": "router"}

    async def metrics(self):
        now = self.clock.now()
        return {
            "pid": os.getpid(),
            "edges": list(self.edge_ids),
            "policy": self.policy,
            "down": sorted(e for e, t in self.down_until.items() if t > now),
            "served_by": dict(self.served_by),
            **self.counters,
        }

"""Cluster local: origen, bordes y router en procesos de un Ray local.

Solo para pruebas, demos y carga. Expone la inyección de fallos
(matar, aislar, curar) que en un despliegue real haría la infraestructura.
"""
import time

import ray
from ray.exceptions import RayActorError

from edge.edge_actor import Edge
from origin.origin_actor import Origin
from router.router_actor import Router


class LocalCluster:
    def __init__(self, n_edges, db, origin_timeout, edge_timeout, cooldown, policy):
        self.origin = Origin.remote(db)
        self.edges = {f"edge-{chr(ord('a') + i)}":
                      Edge.remote(f"edge-{chr(ord('a') + i)}", self.origin, None, origin_timeout)
                      for i in range(n_edges)}
        for eid, handle in self.edges.items():
            ray.get(self.origin.register.remote(eid, handle))
        self.router = Router.remote(self.edges, policy, edge_timeout, cooldown)

    @property
    def edge_ids(self) -> list[str]:
        return sorted(self.edges)

    def kill_edge(self, edge_id: str) -> None:
        """Mata el actor del borde y espera a que deje de responder."""
        handle = self.edges[edge_id]
        ray.kill(handle, no_restart=True)
        for _ in range(100):
            try:
                ray.get(handle.health.remote(), timeout=2)
            except RayActorError:
                return
            time.sleep(0.05)
        raise RuntimeError(f"{edge_id} sigue respondiendo tras el kill")

    def isolate_edge(self, edge_id: str) -> None:
        """Partición simulada borde <-> origen."""
        ray.get(self.edges[edge_id].set_blocked.remote(["origin"]))

    def heal_edge(self, edge_id: str) -> None:
        ray.get(self.edges[edge_id].set_blocked.remote([]))

    def edge_metrics(self, edge_id: str) -> dict:
        return ray.get(self.edges[edge_id].metrics.remote())

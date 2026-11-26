"""Borde con nombre, todavía sin caché.

max_concurrency queda puesto desde el día 1: un actor async sin ese
argumento atiende las peticiones en serie, y el single-flight 
no se podría probar. get, la caché y el origen se añaden mas adelante.
"""
import ray


@ray.remote(max_concurrency=1000)
class Edge:
    def __init__(self, edge_id: str):
        self.id = edge_id
        self.blocked = set()
        self.drop_invalidations = False
        self.state = "CONNECTED"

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
            "state": self.state,
            "blocked": sorted(self.blocked),
            "drop_invalidations": self.drop_invalidations,
        }

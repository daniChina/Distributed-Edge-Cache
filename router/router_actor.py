"""Router sin handle del origen.

Esa ausencia es la regla de las dos redes: el cliente no llega al origen,
todo el contenido pasa por un borde. El día 5 recibirá los handles de los bordes.
"""
import ray


@ray.remote(max_concurrency=1000)
class Router:
    def __init__(self):
        self.edge_ids: list[str] = []

    async def health(self):
        return {"status": "ok", "service": "router"}

    async def metrics(self):
        return {"edges": list(self.edge_ids)}

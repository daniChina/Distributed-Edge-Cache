"""Demo paso a paso del mini-CDN en un Ray local (sin Docker).

    python demo.py
"""
import time

from client.api import CdnClient

cdn = CdnClient.local(n_edges=2, origin_timeout=1.0)


def leer(titulo):
    r = cdn.get("obj-1")
    print(f"{titulo:36} -> {r.status} {r.x_cache or '-':12} {r.edge_id or '-':7} "
          f"v{r.version} {r.body!s:10} edad={r.age:.1f}s")
    return r


print("== 1. publicar con ttl=3s, max_stale=6s")
cdn.put("obj-1", "hola", 3, 6)

print("== 2. MISS y luego HIT")
servidor = leer("primera lectura (esperado MISS)").edge_id
leer("segunda lectura (esperado HIT)")

print("== 3. caduca el TTL: revalida con el origen (304)")
time.sleep(3.5)
leer("tras 3.5 s (esperado REVALIDATED)")

print("== 4. el origen cambia: el borde ve la versión nueva")
cdn.put("obj-1", "adios", 3, 6)
leer("dentro del TTL (esperado HIT v1)")
time.sleep(3.5)
leer("tras el TTL (esperado v2)")

print("== 5. partición borde<->origen: sirve STALE")
cdn.cluster.isolate_edge(servidor)
time.sleep(3.5)
leer("origen aislado (esperado STALE)")
cdn.cluster.heal_edge(servidor)
leer("curada la partición (REVALIDATED)")

print("== 6. se muere el borde que sirve: failover")
cdn.cluster.kill_edge(servidor)
leer("tras el kill (otro borde)")
m = cdn.metrics()
print("router:", m["router"])
print("origen:", m["origin"])
cdn.close()

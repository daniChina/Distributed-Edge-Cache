# API de los actores · días 1 y 2

Los nodos no se llaman por HTTP. El driver obtiene un handle y envía un mensaje:

```python
ref = origin.get.remote("obj-1", etag)   # no bloquea
respuesta = ray.get(ref)                 # bloquea en el driver, con timeout si hace falta
```

Dentro de un actor `async`, la espera es `await ref`, nunca `ray.get`.

## Cliente (`client/api.py`) · el contrato sin Ray

Lo que usa quien consume la CDN. No expone handles ni `ObjectRef`: si Ray desaparece, solo cambia la implementación de esta clase.

```python
from client.api import CdnClient

cdn = CdnClient.connect("origin:6379")   # se une a un cluster (Docker, varios equipos)
cdn = CdnClient.local(n_edges=2)         # o levanta todo en este equipo

cdn.put("k", "hola", ttl=10, max_stale=30)   # publicar -> {key, version, seq}
r = cdn.get("k")                             # leer, siempre a través del router
r.status, r.x_cache, r.version, r.edge_id, r.body
cdn.delete("k")                              # borrar (tombstone)
cdn.metrics()                                # {router: {...}, origin: {...}}
cdn.close()
```

| Operación | Camino | Resultado |
| --- | --- | --- |
| `get(key)` | cliente → router → borde → (origen) | `Result` con `status` 200/404/503. **Nunca lanza** por fallos del sistema: devuelve 503 |
| `put(key, body, ttl, max_stale)` | cliente → origen | `{key, version, seq}` |
| `delete(key)` | cliente → origen | `{key, version, seq, deleted}` o `{status: 404}` |
| `metrics()` | router y origen | contadores |

Las escrituras van al origen (quien publica) y las lecturas por el router. El router nunca tiene el handle del origen.

En modo local, `cdn.cluster` permite inyectar fallos: `kill_edge(id)`, `isolate_edge(id)`, `heal_edge(id)`.

## Mensajes internos (`common/messages.py`)

`Response` sustituye a las cabeceras `X-Cache`, `ETag`, `X-Version`, `X-TTL`, `X-Max-Stale` y `Age`.

| Campo | Significado |
| --- | --- |
| `status` | 200, 304, 404 o, más adelante, 503 |
| `body` | Cuerpo. Vacío en 304 y 404 |
| `x_cache` | Vacío en el origen. El borde pondrá HIT, MISS, REVALIDATED o STALE |
| `version` | Versión del objeto. En un 404 por tombstone conserva la versión del borrado |
| `etag` | `"<versión>-<sha256(cuerpo)[:16]>"`, comillas incluidas |
| `age` | La rellena el borde: `now - validated` |
| `edge_id` | La rellena el borde |
| `stale_reason` | La rellena el borde al servir STALE |
| `ttl`, `max_stale` | Los que guardó el origen para ese objeto |

`Change` es una fila del log: `seq`, `key`, `version`, `deleted`.

## Origin · implementado

Clase `OriginService` en `origin/origin_actor.py`. El actor es `Origin = ray.remote(OriginService)`, nombre `"origin"`.

| Método | Devuelve | Comportamiento |
| --- | --- | --- |
| `get(key, if_none_match=None)` | `Response` | 200 con cuerpo; 304 si el ETag coincide; 404 si no existe o es tombstone |
| `put(key, body, ttl=10, max_stale=30, ctype="application/octet-stream")` | `{key, version, seq}` | `body` es `bytes`. La versión sube de 1 en 1 |
| `delete(key)` | `{key, version, seq, deleted}` o `{status: 404}` | Borrar crea una versión nueva con tombstone. Si no existe, no cambia el log |
| `changes(since=0, limit=1000)` | `{entries, last_seq, min_seq, full_resync}` | `entries` es una lista de `Change` en orden de `seq`. `full_resync` es verdadero si `since + 1 < min_seq` |
| `register(edge_id, handle)` | `{ok, last_seq}` | Guarda el handle. No envía invalidaciones |
| `set_blocked(targets)` | lista ordenada | Anota destinos inalcanzables. Todavía no descarta mensajes |
| `health()` | `{status, service}` | Siempre `ok` si el actor vive |
| `metrics()` | contadores, `last_seq`, `edges`, `blocked` | `get_200`, `get_304`, `get_404`, `put`, `delete`, `changes` |

El ETag débil (`W/"..."`), la lista separada por comas y el comodín `*` se aceptan en `if_none_match`, igual que en el origen HTTP.

## Contrato observable de lectura (lo que debe sobrevivir al rediseño)

El cliente solo depende de **leer un objeto por clave** y de la `Response` que recibe. Nunca habla con el origen.

| Resultado | `status` | `x_cache` | Cuándo |
| --- | --- | --- | --- |
| Copia fresca | 200 | `HIT` | edad < `ttl`; no se consulta el origen |
| Sin copia | 200 | `MISS` | se trae del origen y se guarda |
| Copia caducada, confirmada | 200 | `REVALIDATED` | el origen responde 304 (mismo ETag) o 200 con versión nueva |
| Origen inalcanzable | 200 | `STALE` | edad < `ttl + max_stale`; `stale_reason` explica por qué |
| No existe | 404 | | el origen no tiene la clave o es tombstone |
| Sin servicio | 503 | | origen inalcanzable y sin copia utilizable, o ningún borde responde |

Garantías: (1) por cada clave fría en un borde, peticiones concurrentes producen **una** consulta al origen (single-flight); (2) una copia nunca se sirve con edad ≥ `ttl + max_stale`; (3) el router no tiene acceso al origen.

## Edge · implementado

Actor `Edge`, nombre `"edge-a"` (y los que se creen después). `@ray.remote(max_concurrency=1000)`, métodos `async`. Recibe el handle del origen al crearse.

| Método | Comportamiento |
| --- | --- |
| `get(key)` | Contrato de lectura de arriba. Timeout al origen: 2 s |
| `set_blocked(targets)` | Con `"origin"` en el conjunto, la llamada al origen espera el timeout y falla (partición simulada) |
| `set_fault(drop_invalidations)` | Solo guarda la bandera (el push de invalidaciones es posterior) |
| `set_origin(handle)` | Sustituye el handle del origen |
| `health()` / `metrics()` | `metrics` incluye `hit`, `miss`, `revalidated`, `stale`, `not_found`, `unavailable`, `origin_calls`, `coalesced`, `cached_keys` |
| `invalidate(key, version, seq, deleted)` | Pendiente (día 6) |

## Router · implementado

Actor `Router`, nombre `"router"`. **No tiene parámetro de origen.**

| Método | Comportamiento |
| --- | --- |
| `get(key)` | Ordena los bordes con la política (`rendezvous` por defecto, o `round-robin`), llama al primero con timeout (5 s) y, si falla, pasa al siguiente. Un borde que falla se aparta 5 s. Si ninguno responde: 503 |
| `add_edge(id, handle)` / `remove_edge(id)` | Membresía dinámica |
| `health()` / `metrics()` | `metrics`: `edges`, `policy`, `down`, `served_by`, `requests`, `failovers`, `unavailable` |

## Reloj

`Clock.now()` es `time.monotonic()`. `FakeClock.advance(segundos)` mueve ese reloj en las pruebas. El origen no lo consulta: su orden lo marca el contador de versión, no la hora.

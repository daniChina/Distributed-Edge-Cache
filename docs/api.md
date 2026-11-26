# API de los actores · días 1 y 2

Los nodos no se llaman por HTTP. El driver obtiene un handle y envía un mensaje:

```python
ref = origin.get.remote("obj-1", etag)   # no bloquea
respuesta = ray.get(ref)                 # bloquea en el driver, con timeout si hace falta
```

Dentro de un actor `async`, la espera es `await ref`, nunca `ray.get`.

## Mensajes (`common/messages.py`)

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

## Edge · esqueleto

Actor `Edge`, nombre `"edge-a"` (y los que se creen después). `@ray.remote(max_concurrency=1000)`, métodos `async`.

| Método | Estado |
| --- | --- |
| `health()` | Implementado. Devuelve `{id, state}`. `state` empieza en `CONNECTED` |
| `metrics()` | Implementado. Incluye `blocked` y `drop_invalidations` |
| `set_blocked(targets)` | Implementado. Solo guarda el conjunto |
| `set_fault(drop_invalidations=True)` | Implementado. Solo guarda la bandera |
| `get(key)` | Día 3 |
| `invalidate(key, version, seq, deleted)` | Día 6 |

No recibe el handle del origen. Eso se conecta el día 3, cuando `get` tenga que ir a buscar el objeto.

## Router · esqueleto

Actor `Router`, nombre `"router"`. No tiene parámetro de origen: el router no habla con la fuente de verdad.

| Método | Estado |
| --- | --- |
| `health()` | Implementado. `{status, service}` |
| `metrics()` | Implementado. Lista de bordes, hoy vacía |
| `get(key)` | Día 5, junto con rendezvous, round-robin y failover |

## Reloj

`Clock.now()` es `time.monotonic()`. `FakeClock.advance(segundos)` mueve ese reloj en las pruebas. El origen no lo consulta: su orden lo marca el contador de versión, no la hora.

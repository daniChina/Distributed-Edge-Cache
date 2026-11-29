# Guía del proyecto · P20 Mini-CDN sobre Ray

Esta guía explica el proyecto entero: dónde ejecutarlo, qué hace cada componente, cómo fluye el código y qué significa cada salida que verás en pantalla.

## Índice

1. [¿Dónde puedo ejecutarlo?](#1-dónde-puedo-ejecutarlo)
2. [Idea general en 2 minutos](#2-idea-general-en-2-minutos)
3. [Los 6 conceptos de Ray que usa el proyecto](#3-los-6-conceptos-de-ray-que-usa-el-proyecto)
4. [Componente por componente](#4-componente-por-componente)
5. [Flujo del código, paso a paso](#5-flujo-del-código-paso-a-paso)
6. [Qué significa cada salida esperada](#6-qué-significa-cada-salida-esperada)
7. [Errores y mensajes que vas a encontrar](#7-errores-y-mensajes-que-vas-a-encontrar)
8. [Glosario](#8-glosario)

---

## 1. ¿Dónde puedo ejecutarlo?

**Respuesta corta: empieza por tu consola normal de Windows (PowerShell o CMD). WSL y Docker son planes de respaldo y complementos, no requisitos.**

| Entorno | ¿Hace falta? | Para qué sirve |
| --- | --- | --- |
| **PowerShell / CMD con Python de Windows** | Es la primera opción | Todo: tests, smoke, consola interactiva, carga, demo y experimentos. Ray levanta cada actor como un **proceso separado** de tu PC, así que ya es ejecución distribuida entre procesos |
| **WSL2 (Ubuntu)** | Solo si Ray falla en Windows nativo | Lo mismo, con Ray en Linux, donde está mejor soportado |
| **Docker** | Opcional | Cada nodo en un **contenedor distinto**, unidos en un cluster Ray multi-nodo. Es la demostración más fiel de "varios nodos" |

**Qué no he verificado.** Probé todo el proyecto en Linux. No lo he ejecutado en Windows nativo, y la documentación de Ray marca su soporte en Windows como limitado (beta). Por eso el plan recomendado es:

1. Intenta en PowerShell o CMD con **Python 3.11 o 3.12** (de 64 bits). Si `python -m pytest -q` da `35 passed` y `python -m client.cli` termina en `dias 1 a 5: ok`, ya está: no necesitas nada más.
2. Si Ray se cuelga o da errores de `raylet` o de puertos, pasa a **WSL2** sin cambiar nada del proyecto.
3. Usa **Docker** solo si quieres enseñar contenedores separados (por ejemplo, para la defensa).

**Activar el entorno virtual según la consola:**

| Consola | Comando |
| --- | --- |
| PowerShell | `.venv\Scripts\Activate.ps1` |
| CMD | `.venv\Scripts\activate.bat` |

Los comandos de esta guía son iguales en ambas; solo cambia la activación.

**Cómo comprobar que de verdad son procesos distintos.** El smoke (`python -m client.cli`) imprime una línea con el PID de cada nodo. Si los cinco números son diferentes, el origen, el router y los bordes corren en procesos separados, que es la evidencia de "ejecución distribuida real" que pide la Fase 1.

---

## 2. Idea general en 2 minutos

Una **CDN** acerca el contenido al usuario. Este proyecto la simula con tres tipos de nodos, cada uno un *actor de Ray*:

```
Cliente ──► Router ──► Borde (edge-a / edge-b) ──► Origen
 (lee)     (reparte)   (guarda copias)             (guarda la verdad)
```

- El **origen** es la fuente de verdad. Guarda cada objeto con un número de **versión** y lo persiste en SQLite.
- Los **bordes** guardan copias en memoria para responder rápido. Una copia vale mientras no caduque su **TTL**.
- El **router** decide a qué borde va cada lectura, y si un borde falla, prueba con otro.
- El **cliente** es lo que usa quien consume la CDN. Lee a través del router y publica en el origen.

**Regla de las dos redes:** el router no tiene el handle del origen, así que quien lee nunca llega a la fuente de verdad directamente.

Dos números gobiernan la frescura de cada objeto:

- `ttl`: durante estos segundos la copia es **fresca** y se sirve sin preguntar al origen (`HIT`).
- `max_stale`: segundos **adicionales** durante los que, si el origen no responde, se puede servir la copia vieja (`STALE`). Pasado `ttl + max_stale` sin poder confirmar, el borde responde `503`.

```
edad de la copia:   0 ─────── ttl ─────────── ttl + max_stale ──────►
                    │  HIT    │ revalida con    │ con origen caído:
                    │ (fresca)│ el origen       │ STALE hasta aquí, luego 503
```

---

## 3. Los 6 conceptos de Ray que usa el proyecto

| Concepto | Qué es | Dónde se ve |
| --- | --- | --- |
| **Actor** | Una clase Python que vive en su propio proceso y guarda estado. Se crea con `@ray.remote` | `Edge`, `Router` y `Origin` |
| **Handle** | El "control remoto" de un actor. Con él se le envían mensajes | `edges["edge-a"]`, `origin` |
| **`.remote()`** | Envía un mensaje al actor **sin esperar**. Devuelve un `ObjectRef` (un resguardo del resultado) | `router.get.remote(key)` |
| **`ray.get(ref)`** | Espera el resultado. Se usa desde código normal (cliente, tests) | `client/api.py` |
| **`await ref`** | Lo mismo, pero dentro de un actor `async`, sin bloquearlo | `edge_actor.py`, `router_actor.py` |
| **`ray.kill(actor)`** | Mata el proceso de un actor. Se usa para provocar fallos | `client/local.py`, experimentos |

Otros dos detalles:

- **`max_concurrency=1000`** en `Edge` y `Router`: sin él, un actor `async` atiende las peticiones de una en una y el single-flight no se podría observar.
- **Actores con nombre y recursos** (solo en Docker): cada nodo se registra con un nombre (`"origin"`, `"edge-a"`, `"router"`) y se fija a su contenedor con un recurso lógico, por ejemplo `{edge_a: 1}`.

---

## 4. Componente por componente

### 4.1 `common/` · piezas compartidas

| Archivo | Qué contiene |
| --- | --- |
| `messages.py` | `Response`: el mensaje que reemplaza a las cabeceras HTTP. `Change`: una fila del log de cambios |
| `clock.py` | `Clock` (reloj monotónico real) y `FakeClock` (para pruebas de TTL sin esperar) |
| `config.py` | Valores por defecto: `DEFAULT_TTL=10`, `DEFAULT_MAX_STALE=30`, `LOG_RETENTION=10000` |
| `net.py` | `is_blocked(blocked, target)`: la partición simulada |
| `ray_node.py` | Arranque de nodos Ray **dentro de contenedores** (`start_head`, `start_worker`, `spawn`, `wait_actor`). No se usa en modo local |

**`Response`** y sus campos:

| Campo | Significado |
| --- | --- |
| `status` | 200 (con cuerpo), 304 (sin cambios, solo entre borde y origen), 404, 503 |
| `body` | El contenido. Vacío en 304, 404 y 503 |
| `x_cache` | Cómo se sirvió: `HIT`, `MISS`, `REVALIDATED` o `STALE`. Vacío si no aplica |
| `version` | Versión del objeto |
| `etag` | Huella del contenido: `"<versión>-<primeros 16 hex de sha256(cuerpo)>"`, con comillas |
| `age` | Segundos desde que el borde confirmó por última vez esa copia con el origen |
| `edge_id` | Qué borde respondió |
| `stale_reason` | Por qué se sirvió `STALE`, o por qué hubo `503` |
| `ttl`, `max_stale` | Los valores que guardó el origen para ese objeto |

### 4.2 `origin/` · la fuente de verdad

**`store.py` (clase `Store`)** es la base de datos SQLite. Tiene dos tablas:

- `objects`: una fila por clave, con `body`, `version`, `deleted`, `ttl`, `max_stale`.
- `changes`: un **log ordenado** de cada modificación (`seq`, `key`, `version`, `deleted`).

Reglas que garantiza:

- Cada escritura sube la versión **de 1 en 1** (`put` → v1, otro `put` → v2...).
- El objeto y su entrada en el log se escriben en **una sola transacción**.
- Un borrado no elimina la fila: crea una **versión nueva marcada como tombstone** (`deleted=1`). Un segundo `delete` sobre lo ya borrado devuelve `None`.
- El log se trunca a las últimas `LOG_RETENTION` entradas. Si alguien pide cambios desde un `seq` ya truncado, recibe `full_resync=True` (debe resincronizar todo).

**`origin_actor.py` (clase `OriginService`, convertida en actor con `Origin = ray.remote(OriginService)`)** es la capa que habla con el resto:

| Método | Qué hace |
| --- | --- |
| `get(key, if_none_match)` | 404 si no existe o es tombstone. Si el ETag recibido coincide con el actual → **304** sin cuerpo. Si no → **200** con cuerpo, versión, ETag, `ttl` y `max_stale` |
| `put(key, body, ttl, max_stale, ctype)` | Exige `bytes`. Guarda y devuelve `{key, version, seq}` |
| `delete(key)` | Crea el tombstone. Devuelve `{key, version, seq, deleted}`, o `{status: 404}` si no existía |
| `changes(since, limit)` | Devuelve el log desde `since` |
| `register(edge_id, handle)` | Guarda el handle de un borde (para una futura invalidación por push) |
| `set_blocked(targets)` | Solo anota destinos; **todavía no corta nada** |
| `health()` / `metrics()` | Estado y contadores (`get_200`, `get_304`, `get_404`, `put`, `delete`, `changes`, `last_seq`, `edges`, `blocked`, `pid`) |

La comparación de ETag acepta lista separada por comas, comodín `*` y prefijo débil `W/`.

**`serve.py`** (solo Docker) arranca el head del cluster Ray, crea el actor `origin`, escribe `/tmp/p20-ready` cuando responde a `health` y se queda vivo.

**`app.py`** es una versión **heredada** del origen como servidor HTTP (FastAPI). **No participa en el flujo Ray**; solo la ejercita `tests/test_origin_api.py`.

### 4.3 `edge/` · el borde

| Archivo | Responsabilidad |
| --- | --- |
| `cache.py` | `Entry` (cuerpo, versión, ETag, `validated`, `ttl`, `max_stale`) y `Cache` (un diccionario). `validated` es el instante de la **última confirmación con el origen**; la edad es `ahora − validated` |
| `decide.py` | Funciones puras. `decide(entry, now)` devuelve `miss` (sin copia), `fresh` (edad < ttl) o `revalidate`. `can_fall_back_to_stale` dice si se puede servir `STALE` (edad < ttl + max_stale) |
| `singleflight.py` | `SingleFlight.do(key, fn)`: si ya hay una consulta en vuelo para esa clave, los demás **esperan su resultado** en vez de lanzar otra. Cuenta cuántos se ahorró en `coalesced` |
| `edge_actor.py` | El actor `Edge` que une todo lo anterior |
| `eviction.py` | Vacío: la expulsión por tamaño no está implementada |
| `serve.py` | (Docker) se une al cluster, busca el origen, crea su `Edge` y se registra en el origen |

**Métodos de `Edge`:**

| Método | Qué hace |
| --- | --- |
| `get(key)` | Lógica principal (ver [flujo 5.2](#52-lectura-por-el-router-miss-hit-y-revalidación)) |
| `set_blocked(targets)` | Con `["origin"]`, simula una partición borde↔origen |
| `set_fault(drop_invalidations)` | Solo guarda una bandera (la invalidación aún no existe) |
| `set_origin(handle)` | Cambia el handle del origen |
| `health()` / `metrics()` | Estado y contadores |

**Contadores de `Edge.metrics()`:**

| Contador | Se incrementa cuando... |
| --- | --- |
| `hit` | Se sirvió una copia fresca |
| `miss` | No había copia y se trajo del origen |
| `revalidated` | La copia caducada se confirmó (304) o se renovó (200 con versión nueva) |
| `stale` | Se sirvió una copia vieja porque el origen no respondía |
| `not_found` | El origen dijo 404 |
| `unavailable` | Se devolvió 503 |
| `origin_calls` | Se intentó una llamada al origen |
| `coalesced` | Una petición esperó a otra en vuelo (single-flight) en vez de ir al origen |
| `cached_keys` | Las claves guardadas ahora mismo |

Los contadores de `hit`, `miss`, etc. los cuenta quien **lidera** la consulta. Las peticiones que esperan en single-flight solo suman a `coalesced`, así que `hit + miss + ...` puede ser menor que el total de peticiones.

### 4.4 `router/` · el reparto

**`policies.py`** (funciones puras):

- **`rendezvous(key, edge_ids)`**: para cada borde calcula `sha256("<borde>|<clave>")`, ordena de mayor a menor y devuelve la lista. El primero es el destino; el resto, el orden de failover. Ventajas: la misma clave cae **siempre** en el mismo borde, y si un borde desaparece solo se mueven **sus** claves.
- **`RoundRobin`**: rota el punto de partida en cada petición.

**`router_actor.py` (`Router`):**

| Método | Qué hace |
| --- | --- |
| `get(key)` | Pide la clave a un borde con timeout; si falla, pasa al siguiente (ver [flujo 5.4](#54-caída-de-un-borde-failover)). Si ninguno responde → 503 `"ningún borde disponible"` |
| `add_edge` / `remove_edge` | Cambian la membresía |
| `health()` / `metrics()` | Estado y contadores |

Parámetros: `policy` (`rendezvous` por defecto), `edge_timeout` (5 s) y `cooldown` (5 s: tiempo que un borde fallido se aparta).

**Contadores de `Router.metrics()`:** `edges` (membresía), `policy`, `down` (bordes apartados ahora), `served_by` (respuestas por borde, incluidos los 404), `requests`, `failovers` (veces que hubo que pasar a otro borde) y `unavailable` (503 por falta total de bordes).

### 4.5 `client/` · lo que usa el consumidor

| Archivo | Qué contiene |
| --- | --- |
| `api.py` | **`CdnClient`**: `get`, `put`, `delete`, `metrics`. Es el contrato sin Ray. `get` nunca lanza por fallos del sistema: devuelve `Result(status=503)` |
| `local.py` | `LocalCluster`: crea origen, bordes y router en un Ray local y permite inyectar fallos (`kill_edge`, `isolate_edge`, `heal_edge`) |
| `cli.py` | Línea de comandos: `smoke` (por defecto), `repl`, `get`, `put`, `delete`, `metrics`, `load` |
| `loadgen.py` | Generador de carga Zipf |

**Dos formas de obtener un cliente:** `CdnClient.local(n_edges=2)` levanta todo en tu PC; `CdnClient.connect("origin:6379")` se une a un cluster ya levantado (Docker).

**Camino de cada operación:** las **lecturas** van cliente → router → borde → (origen). Las **escrituras** (`put`, `delete`) van directo al origen, porque son del que publica contenido.

### 4.6 `experiments/`

`run_phase1.py` ejecuta los escenarios E1 a E5 y escribe los resultados en `experiments/results/`. E6 (carga Zipf) sale del comando `load`. `scenarios.py`, `faults.py` y `analyze.py` son marcadores vacíos para fases posteriores.

### 4.7 `tests/` (35 pruebas)

| Archivo | Qué comprueba |
| --- | --- |
| `test_store.py` | Versiones, ETag, tombstone, orden y truncado del log |
| `test_origin_service.py` | 200/304/404, orden de cambios, registro de bordes, rechazo de cuerpos `str` |
| `test_origin_api.py` | El origen HTTP heredado (FastAPI) |
| `test_clock.py` | Reloj falso y reloj monotónico |
| `test_smoke_ray.py` | Matar un actor no tumba a los otros |
| `test_policies.py` | Rendezvous (determinista, mínimo movimiento al quitar un borde) y round-robin |
| `test_edge_router_ray.py` | MISS→HIT, revalidación 304, nueva versión, 404 tras borrar, `STALE`→`503`, single-flight, failover y 503 total |
| `test_client.py` | Contrato del cliente, failover transparente, 503 sin excepción y generador de carga |

### 4.8 Otros

- `demo.py`: demostración guiada de 6 pasos usando el cliente.
- `Dockerfile` de `origin/`, `edge/` y `router/`: una imagen por tipo de nodo (opcional).

---

## 5. Flujo del código, paso a paso

### 5.1 Publicar un objeto (`put`)

```
CdnClient.put("k", "hola", ttl=10, max_stale=30)          client/api.py
  └─ origin.put.remote(...) + ray.get                      mensaje al actor origen
       └─ OriginService.put                                origin/origin_actor.py
            └─ Store.put → Store._write                    origin/store.py
                 una transacción SQLite:
                   1. lee la versión actual (0 si es nueva)
                   2. escribe el objeto con versión + 1
                   3. añade una fila al log "changes" (da el seq)
                   4. trunca el log antiguo
            └─ _note_change: escribe una línea de log
       devuelve {key, version, seq}
```

### 5.2 Lectura por el router: MISS, HIT y revalidación

```
CdnClient.get("k")                                          client/api.py
  └─ router.get.remote("k") + ray.get(timeout=30)
       └─ Router.get                                        router/router_actor.py
            ├─ requests += 1
            ├─ _candidates("k") → rendezvous("k", bordes vivos) → [edge-b, edge-a]
            └─ para el primero: await wait_for(edge.get.remote("k"), edge_timeout)
                 └─ Edge.get                                edge/edge_actor.py
                      ├─ decide(entry, now)                 edge/decide.py
                      │    ├─ FRESH ──► hit += 1 ──► Response 200 "HIT"
                      │    └─ MISS o REVALIDATE:
                      └─ flight.do("k", _fetch)             edge/singleflight.py
                           └─ _fetch("k")
                                ├─ etag = ETag de la copia vieja (o None)
                                ├─ _call_origin("k", etag)
                                │    └─ origin.get.remote("k", etag), con timeout
                                │         └─ OriginService.get → Store.get
                                │              404 | 304 | 200 (con cuerpo)
                                └─ según la respuesta:
                                     304            → renueva "validated" → REVALIDATED
                                     200, sin copia → guarda la copia     → MISS
                                     200, con copia → sustituye la copia  → REVALIDATED
                                     404            → borra la copia      → 404
            ├─ served_by[borde] += 1
            └─ devuelve la Response
  └─ el cliente la convierte en Result
```

**Lo clave:** si la copia está fresca, el origen **ni se entera**. Si caducó, el borde no vuelve a descargar el cuerpo si no cambió: pregunta con el ETag y el origen responde 304.

**Single-flight:** si llegan 50 peticiones a la vez para una clave fría, la primera lanza `_fetch`. Las otras 49 detectan que hay una consulta en vuelo y esperan su resultado. El origen recibe una sola llamada.

### 5.3 Origen caído o aislado: `STALE` y `503`

```
Edge.get → _fetch → _call_origin
   ├─ si "origin" está en self.blocked (partición simulada):
   │     espera origin_timeout completo y lanza OriginUnreachable
   ├─ si el origen no contesta a tiempo: OriginUnreachable("timeout")
   └─ si el actor del origen murió:      OriginUnreachable("RayActorError")
Edge.get captura OriginUnreachable:
   ├─ can_fall_back_to_stale(entry, ahora)?   → edad < ttl + max_stale
   │     sí → Response 200 "STALE" (+ stale_reason)
   └─     no → Response 503
```

Dos efectos importantes que mide el experimento E2:

1. **Cada respuesta `STALE` tarda lo que dura el timeout**, porque el borde no recuerda que el origen está caído y lo vuelve a intentar en cada petición.
2. **El límite se evalúa después de esperar el timeout.** La ventana real de `STALE` es `ttl + max_stale − timeout`.

### 5.4 Caída de un borde: failover

```
Router.get("k")
  └─ candidatos = [edge-b, edge-a]
       ├─ intenta edge-b
       │     ├─ el actor está muerto → RayActorError (inmediato)
       │     ├─ o tarda más de edge_timeout → TimeoutError
       │     └─ ⇒ down_until[edge-b] = ahora + cooldown   (se aparta 5 s)
       └─ failovers += 1 → intenta edge-a → responde → served_by[edge-a] += 1
```

- Un borde **muerto** se detecta al instante porque Ray lo avisa. Un borde **lento** solo se detecta por timeout (experimento E4).
- `ActorUnavailableError` (actor en reinicio) y `ActorDiedError` son subclases de `RayActorError`, así que el router las captura igual.
- Si **todos** están apartados, el router los prueba todos de nuevo en vez de rendirse.

### 5.5 Arranque en Docker (modo cluster)

```
origin/serve.py:  start_head()  → ray start --head --port 6379
                  init_driver() → ray.init(address="auto", namespace="p20")
                  spawn(Origin, "origin", ...)   → actor con nombre, fijado a su contenedor
edge/serve.py:    start_worker() → espera el puerto 6379 y hace ray start --address=origin:6379
                  wait_actor("origin") → spawn(Edge, ...) → origin.register(edge_id, handle)
router/serve.py:  wait_actor(cada borde de EDGES) → spawn(Router, "router", edges)
```

Por eso los **bordes deben arrancar antes que el router**: el router busca por nombre a los bordes de `EDGES` al arrancar y espera a que existan.

---

## 6. Qué significa cada salida esperada

### 6.1 `python -m pytest -q`

```
35 passed, 1 warning in 95.00s
```

Los 35 tests pasaron. El warning es de `fastapi` y es inofensivo. Los puntos (`.`) que se ven mientras corre son tests individuales.

### 6.2 `python -m client.cli` (smoke)

Salida real, con su explicación línea por línea:

```
health {'status': 'ok', 'service': 'origin'}
edge {'id': 'edge-a', 'state': 'CONNECTED'}
edge {'id': 'edge-b', 'state': 'CONNECTED'}
router {'status': 'ok', 'service': 'router'}
```
Los cuatro actores respondieron a `health`: están vivos.

```
procesos (pid) {'driver': 3906, 'origin': 4068, 'router': 4156, 'edge-a': 4103, 'edge-b': 4130}
```
El PID de cada nodo. **Todos distintos = cada actor corre en su propio proceso.** Si alguno se repitiera, el smoke imprimiría `FALLÓ` y terminaría con error. Tus números serán otros.

```
put {'key': 'obj-1', 'version': 1, 'seq': 1}
get 200 1 "1-b221d9dbb083a7f3" b'hola'
get-etag 304 1
```
Se publicó `obj-1` como versión 1 (`seq` es la posición en el log). Leerlo directamente del origen da `200`, versión `1`, su ETag y el cuerpo. Volver a pedirlo **con ese ETag** da `304`: "no ha cambiado". Esto prueba la revalidación.

```
put {'key': 'obj-1', 'version': 2, 'seq': 2}
changes [(1, 'obj-1', 1, False), (2, 'obj-1', 2, False)]
```
Segunda publicación: versión 2. El log tiene dos entradas, `(seq, clave, versión, borrado)`, en orden.

```
router.get #1 200 MISS edge-b 2 b'adios'
router.get #2 200 HIT  edge-b 2 b'adios'
router.get inexistente 404
```
Lectura por el router. La primera es `MISS` (el borde no tenía copia y fue al origen) y trae la **versión 2**. La segunda es `HIT` en el **mismo borde** (rendezvous) y no toca el origen. Una clave que no existe da `404`. El borde puede ser `edge-a` o `edge-b` en tu ejecución.

```
kill edge-b -> RayActorError
origen tras el kill 200 2 b'adios'
router tras el kill {'status': 'ok', 'service': 'router'}
```
Se mató el borde que sirvió. Ray lo notificó como `RayActorError`. El origen y el router siguen funcionando: el fallo de un nodo no tumba a los demás.

```
router.get tras el kill 200 MISS edge-a
failover ok: edge-b -> edge-a
```
La misma lectura ahora la sirve **el otro borde**, con `MISS` porque su caché estaba vacía. El cliente no vio ningún error.

```
router metrics {'pid': 4156, 'edges': ['edge-a', 'edge-b'], 'policy': 'rendezvous',
                'down': ['edge-b'], 'served_by': {'edge-b': 3, 'edge-a': 1},
                'requests': 4, 'failovers': 1, 'unavailable': 0}
dias 1 a 5: ok
```
Resumen del router: 4 peticiones (la 1ª, la 2ª, la inexistente y la posterior al kill); 3 las atendió `edge-b` (incluido el 404) y 1 `edge-a`; hubo 1 failover; `edge-b` figura apartado (`down`) durante el cooldown de 5 s; y ninguna petición se quedó sin servicio. `dias 1 a 5: ok` significa que todas las comprobaciones internas pasaron. Si alguna falla, el programa imprime un mensaje `FALLÓ` y termina con código 1.

### 6.3 `python demo.py`

Cada línea tiene el formato `titulo -> status x_cache borde version cuerpo edad`.

| Paso | Salida | Qué demuestra |
| --- | --- | --- |
| 1-2 | `200 MISS ... v1`, luego `200 HIT ... v1` | Primera lectura trae del origen; la segunda usa la caché |
| 3 | `200 REVALIDATED ... v1` | Pasó el TTL; el origen respondió 304; la edad vuelve a 0 |
| 4 | `HIT v1`, luego `REVALIDATED v2` | Dentro del TTL el borde **no se entera** del cambio (sirve v1). Tras caducar, ve la versión nueva (un 200 con versión distinta también cuenta como `REVALIDATED`) |
| 5 | `200 STALE ... edad=4.5s`, luego `REVALIDATED` | Con el origen aislado se sirvió la copia vieja (edad 4,5 s > ttl 3 s). Al curar la partición, el borde revalida |
| 6 | `200 MISS` en el otro borde | Tras matar el borde, el otro responde con caché vacía |

La última parte imprime las métricas del router y del origen. En el origen, `get_200` y `get_304` son pocos aunque hubo muchas lecturas: la caché absorbió el resto.

### 6.4 `python -m client.cli repl`

| Lo que escribes | Salida | Significado |
| --- | --- | --- |
| `put saludo hola 3 6` | `{'key': 'saludo', 'version': 1, 'seq': 1}` | Publicado con ttl 3 s y max_stale 6 s |
| `get saludo` | `200 MISS        edge-a v1 edad=0.0s b'hola'` | Primera lectura |
| `get saludo` | `200 HIT         edge-a v1 edad=0.0s b'hola'` | Segunda: caché |
| `get no-existe` | `404` | La clave no existe |
| `edges` | `edge-a {'hit': 1, 'miss': 1, ... 'cached_keys': ['saludo']}` | Estado de la caché de cada borde. El otro, vacío |
| `isolate edge-a` | `edge-a aislado del origen` | Partición simulada |
| `get saludo` (pasados ~3 s) | `200 STALE ...` | Origen inalcanzable, dentro de la ventana. Tarda ≈ 2 s |
| `get saludo` (pasados ~7 s) | `503 timeout (partición simulada)` | Ya no hay copia utilizable |
| `heal edge-a` / `heal edge-b` | `... reconectado` | Fin de la partición |
| `kill edge-a` | `edge-a muerto` | Mata el actor |
| `metrics` | JSON del router y del origen | Contadores |

En la salida de `edges`, `origin_calls` cuenta **intentos de llamada al origen**, incluidos los que fallaron por partición.

### 6.5 `python -m client.cli load ...`

```
{
  "requests": 3000, "reads": 2943, "writes": 57,     ← operaciones totales y su mezcla
  "keys": 200, "concurrency": 8, "zipf_s": 1.1,      ← parámetros de la carga
  "seed": 42,                                        ← misma semilla = mismo plan de operaciones
  "wall_s": 9.23, "throughput_rps": 325.2,           ← duración total y peticiones por segundo
  "ok": 2943, "errors_503": 0, "not_found": 0,       ← lecturas 200, 503 y 404
  "by_x_cache": {"HIT": 2637, "MISS": 192, "REVALIDATED": 114},
  "hit_ratio": 0.896,                                ← HIT / lecturas ok
  "served_without_full_fetch_ratio": 0.935,          ← (HIT + REVALIDATED + STALE) / lecturas ok
  "stale_version_reads": 881,                        ← lecturas con versión < la última publicada
  "latency_ms": {"p50": 23.57, "p95": 37.33, "p99": 47.98, "max": 79.57},
  "served_by": {"edge-a": 1135, "edge-b": 1808}      ← reparto entre bordes
}
```

- **Zipf**: pocas claves reciben la mayoría del tráfico, como en una CDN real.
- **`p50`/`p95`/`p99`**: el 50 %, 95 % y 99 % de las lecturas tardaron menos que ese valor.
- **`stale_version_reads`**: sin invalidación por push, un borde puede servir una versión anterior hasta que caduque su TTL. Es una estimación: con varios clientes concurrentes parte puede ser una carrera legítima.
- El detalle por operación queda en el CSV (`i, t_s, op, key, status, x_cache, edge, version, known_version, stale_version, latency_ms`).

### 6.6 `python -m experiments.run_phase1`

Imprime el JSON de cada escenario y lo guarda en `summary.json`. Campos principales:

| Escenario | Campo | Significado |
| --- | --- | --- |
| **E1** crash bajo carga | `client_visible_errors` | Errores que vio el cliente (esperado: 0) |
| | `first_request_after_kill_ms` | Tiempo de la primera lectura tras matar el borde (incluye failover y MISS) |
| | `x_cache_after_kill` | Reparto de resultados tras el kill (1 `MISS` y el resto `HIT`) |
| | `origin_get_200` | Cuerpos que sirvió el origen: 2 = el original + el del borde de relevo |
| **E2** partición | `first_stale_at_s` | Cuándo apareció el primer `STALE` (al caducar el TTL) |
| | `first_503_at_s` | Cuándo apareció el primer 503 |
| | `stale_latency_ms_typical` | Lo que tarda cada respuesta `STALE` (≈ el timeout) |
| | `after_heal` | Resultado tras curar la partición |
| **E3** single-flight | `origin_calls` | Llamadas al origen (esperado: 1) |
| | `coalesced` | Peticiones que esperaron a otra en vuelo |
| **E4** borde lento | `edge_a_sigue_vivo` | El borde apartado no estaba muerto |
| | `primera_peticion_ms` / `segunda_peticion_ms` | Coste del timeout la primera vez y no después |
| **E5** reinicio | `primer_error_visto` | Error durante el reinicio (`ActorUnavailableError`) |
| | `tras_reinicio` | `MISS`: la caché se perdió |

### 6.7 Los CSV de `experiments/results/`

| Archivo | Columnas |
| --- | --- |
| `e1_crash_borde.csv` | `i` (nº de petición), `t_ms`, `after_kill`, `status`, `x_cache`, `edge`, `latency_ms`. El salto de `edge` en la fila 100 es el failover |
| `e2_particion.csv` | `t_s`, `status`, `x_cache`, `age_s`, `latency_ms`, `reason`. Verás la transición `HIT → STALE → 503` |
| `e4_borde_lento.csv` | `i`, `status`, `edge`, `x_cache`, `latency_ms`. Primera fila ≈ 1000 ms; el resto ≈ 6 ms |
| `e6_carga_zipf.csv` | Una fila por operación (columnas del apartado anterior) |

### 6.8 Logs de Docker

| Línea | Significado |
| --- | --- |
| `cluster en <ip>:6379` | El head de Ray quedó levantado |
| `unido a origin:6379 como <ip>` | Un nodo se unió al cluster |
| `ray start intento N falló ...` | El nodo reintenta unirse (normal durante el arranque) |
| `origin listo {...}`, `edge-a listo {...}`, `router listo {...}` | El actor respondió a `health`: ese nodo está operativo |
| `namespace p20` | El espacio de nombres donde viven los actores |

---

## 7. Errores y mensajes que vas a encontrar

**Mensajes que ve quien lee (`Result.stale_reason` o `Response.stale_reason`):**

| Mensaje | Origen | Significado |
| --- | --- | --- |
| `timeout (partición simulada)` | Borde | El borde estaba aislado con `set_blocked(["origin"])` y esperó el timeout |
| `timeout` | Borde | El origen no respondió a tiempo |
| `origin_unreachable: ...` | Borde | Prefijo de un `STALE`: se sirvió la copia vieja y se indica la causa |
| `RayActorError` / `ActorUnavailableError` | Borde | El actor del origen está muerto o reiniciándose |
| `borde sin origen configurado` | Borde | Se creó el `Edge` sin handle del origen |
| `ningún borde disponible` | Router | Todos los bordes fallaron o estaban apartados |
| `timeout del cliente` | Cliente | El router no contestó en 30 s |
| `router no disponible: ...` | Cliente | El actor del router murió |

**Errores de uso o de entorno:**

| Mensaje | Causa y solución |
| --- | --- |
| `'get' necesita un cluster en marcha: usa --address ...` | `get`, `put`, `delete` y `metrics` por CLI necesitan un cluster Docker. En tu PC usa `repl` o `load` |
| `falta la dirección del cluster` | Llamaste a `CdnClient.connect()` sin dirección ni `RAY_HEAD` |
| `ModuleNotFoundError` | Estás fuera de la raíz del proyecto, o no activaste el entorno virtual |
| `file_system_monitor ... over 95% full` | Poco espacio libre en el disco donde Ray guarda archivos temporales. No afecta a la lógica |
| `Actor ... has constructor arguments in the object store and max_restarts > 0` | Aviso de Ray en E5: si esos argumentos se pierden, el reinicio fallaría |
| `kill FALLÓ` / `FALLÓ: dos nodos comparten proceso` / `FALLÓ: no hubo failover...` | Una comprobación del smoke no se cumplió; el mensaje dice cuál |

---

## 8. Glosario

| Término | Significado |
| --- | --- |
| **Origen** | Nodo con la copia autoritativa de cada objeto |
| **Borde (edge)** | Nodo que guarda copias para responder rápido |
| **Router** | Nodo que decide qué borde atiende cada lectura |
| **Actor** | Proceso de Ray con estado propio que se comunica por mensajes |
| **Handle** | Referencia para enviar mensajes a un actor |
| **TTL** | Segundos durante los que una copia se considera fresca |
| **max_stale** | Segundos extra en que se puede servir una copia vieja si el origen no responde |
| **ETag** | Huella del contenido y la versión; permite preguntar "¿ha cambiado?" |
| **304** | "No ha cambiado": respuesta sin cuerpo a una consulta con ETag |
| **Tombstone** | Marca de borrado versionada: el objeto "existe" como borrado |
| **HIT** | Servido desde copia fresca, sin consultar al origen |
| **MISS** | No había copia; se trajo del origen |
| **REVALIDATED** | Copia caducada confirmada o renovada por el origen |
| **STALE** | Copia vieja servida porque el origen no respondía |
| **Single-flight** | Una sola consulta al origen por clave, aunque haya muchas peticiones simultáneas |
| **Rendezvous (HRW)** | Reparto que asigna cada clave a un borde de forma estable |
| **Failover** | Pasar a otro borde cuando el elegido falla |
| **Cooldown** | Tiempo que un borde fallido se aparta del reparto |
| **Partición** | Dos nodos vivos que no pueden comunicarse entre sí |
| **Zipf** | Distribución donde pocas claves concentran la mayoría de las peticiones |
| **Hit ratio** | Fracción de lecturas servidas como `HIT` |
| **Percentil (p95)** | Valor por debajo del cual queda ese porcentaje de las mediciones |

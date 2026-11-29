# P20 · Caché de borde y CDN sobre Ray

Mini-CDN construida con **actores de Ray**: un origen que guarda la verdad, varios bordes que guardan copias y un router que reparte las peticiones. Es el prototipo de la **Fase 1**: funciona sobre Ray y documenta qué le debe a Ray antes de rediseñarlo sin él.

## Índice


1. [Problema](#1-el-problema)
2. [Arquitectura](#2-arquitectura)
3. [Cómo se comporta (flujos)](#3-cómo-se-comporta-flujos)
4. [Contrato de lectura](#4-contrato-de-lectura)
5. [Estructura del repositorio](#5-estructura-del-repositorio)
6. [Probarlo paso a paso (Windows, sin Docker)](#6-probarlo-paso-a-paso-windows-sin-docker)
7. [Experimentos de fallos](#7-experimentos-de-fallos)
8. [Si algo falla](#9-si-algo-falla)
9. [Entrega de la Fase 1](#10-entrega-de-la-fase-1)
10. [Límites conocidos](#11-límites-conocidos)

---

## 1. El problema

Una CDN acerca el contenido al usuario. Un **origen** guarda la fuente de verdad (objetos versionados), varios **bordes** guardan copias para responder rápido, y un **router** decide a qué borde va cada petición.

Cada nodo es un **actor de Ray**: un proceso con estado propio que solo se comunica con los demás mediante mensajes (`actor.metodo.remote(...)`), sin memoria compartida. Esto reproduce el modelo de un sistema distribuido real:

- **Red asíncrona:** no hay límite garantizado para la entrega de un mensaje.
- **Fallos por parada, omisión y partición:** un nodo puede morir, no responder o quedar aislado.
- **Decisiones basadas en timeouts:** un nodo lento y uno caído se parecen desde fuera.



| Tema | Qué hace |
| --- | --- |
| Versionado | Cada `put` sube la versión de 1 en 1; el ETag es `"<versión>-<sha256[:16]>"` |
| Frescura | Cada objeto tiene `ttl` (cuánto se considera fresco) y `max_stale` (cuánto más puede servirse si el origen no responde) |
| Revalidación | Pasado el TTL, el borde pregunta con `If-None-Match`; el origen contesta 304 (sin cuerpo) o 200 (versión nueva) |
| Single-flight | Para una clave fría, N peticiones concurrentes producen **una** consulta al origen |
| Reparto | El router elige borde por rendezvous (misma clave → mismo borde) o round-robin |
| Failover | Si un borde falla o tarda demasiado, el router prueba el siguiente |

## 2. Arquitectura

![Arquitectura](docs/arquitectura.svg)

*(Versión PNG: `docs/arquitectura.png`.)*

Las dos capas del diagrama son importantes: la de arriba es **código de la aplicación** y la de abajo, el **runtime de Ray** del que depende. El mapa completo de esa dependencia está en [`docs/fase1_mapa_dependencias.md`](docs/fase1_mapa_dependencias.md).

**Regla de las dos redes:** el router **no tiene el handle del origen**. El cliente no puede leer la fuente de verdad: todo el contenido pasa por un borde.

### Componentes

```mermaid
flowchart LR
    C["Cliente<br/>client/cli.py"] -->|"get(key)"| R["Router<br/>actor router"]
    R -->|"get(key)"| A["Borde edge-a<br/>caché + single-flight"]
    R -->|"get(key)"| B["Borde edge-b<br/>caché + single-flight"]
    A -->|"get(key, If-None-Match)"| O[("Origen<br/>actor origin + SQLite")]
    B -->|"get(key, If-None-Match)"| O
    R -. "NO existe: sin handle del origen" .- O
```

## 3. Cómo se comporta (flujos)

### 3.1 Lectura normal: MISS, HIT y revalidación

```mermaid
sequenceDiagram
    participant C as Cliente
    participant R as Router
    participant E as Borde
    participant O as Origen
    Note over C,O: 1) Clave fría
    C->>R: get(k)
    R->>E: get(k)
    E->>O: get(k)
    O-->>E: 200 v1 + ETag
    E-->>R: 200 MISS
    R-->>C: 200 MISS
    Note over C,O: 2) Dentro del TTL
    C->>R: get(k)
    R->>E: get(k)
    E-->>R: 200 HIT (sin tocar el origen)
    R-->>C: 200 HIT
    Note over C,O: 3) TTL caducado
    C->>R: get(k)
    R->>E: get(k)
    E->>O: get(k, If-None-Match)
    O-->>E: 304
    E-->>R: 200 REVALIDATED
    R-->>C: 200 REVALIDATED
```

### 3.2 Decisión del borde

```mermaid
flowchart TD
    A["get(key)"] --> B{"¿Hay copia?"}
    B -- no --> F["Consultar origen"]
    B -- sí --> C{"¿Edad menor que ttl?"}
    C -- sí --> H["200 HIT"]
    C -- no --> F
    F --> G{"¿Respuesta del origen?"}
    G -- "200, sin copia previa" --> M["Guardar. 200 MISS"]
    G -- "200, con copia previa" --> V["Guardar. 200 REVALIDATED"]
    G -- 304 --> V2["Renovar edad. 200 REVALIDATED"]
    G -- 404 --> N["Borrar copia. 404"]
    G -- "timeout o error" --> S{"¿Edad menor que ttl + max_stale?"}
    S -- sí --> ST["200 STALE"]
    S -- no --> U["503"]
```

### 3.3 Caída de un borde: failover

```mermaid
sequenceDiagram
    participant C as Cliente
    participant R as Router
    participant A as edge-a
    participant B as edge-b
    participant O as Origen
    C->>R: get(k)
    R->>A: get(k)
    A-->>R: 200 HIT
    R-->>C: 200 HIT
    Note over A: ray.kill(edge-a)
    C->>R: get(k)
    R->>A: get(k)
    A--xR: RayActorError (inmediato)
    Note over R: marca edge-a como caído (cooldown)
    R->>B: get(k)
    B->>O: get(k)
    O-->>B: 200
    B-->>R: 200 MISS
    R-->>C: 200 MISS
```

Un borde **muerto** se detecta al instante (Ray lo notifica). Un borde **lento** solo se detecta por timeout, y no se puede distinguir de uno caído. Esa diferencia es el núcleo de los experimentos.

### 3.4 Línea de tiempo de una partición borde ↔ origen

Con `ttl = 2 s`, `max_stale = 4 s` y el origen inalcanzable desde el borde:

```mermaid
flowchart LR
    T0["0 a 2 s<br/>HIT<br/>copia fresca"] --> T1["2 a 6 s<br/>STALE<br/>cada respuesta paga el timeout"] --> T2["más de 6 s<br/>503<br/>sin copia utilizable"]
    T2 -. "se cura la partición" .-> T3["REVALIDATED"]
```

## 4. Contrato de lectura

El cliente (`client/api.py`) solo depende de **leer un objeto por clave**. No ve actores ni `ObjectRef`.

| Resultado | `status` | `x_cache` | Cuándo |
| --- | --- | --- | --- |
| Copia fresca | 200 | `HIT` | edad < `ttl`; no se consulta el origen |
| Sin copia | 200 | `MISS` | se trae del origen y se guarda |
| Copia caducada, confirmada | 200 | `REVALIDATED` | el origen responde 304, o 200 con versión nueva |
| Origen inalcanzable | 200 | `STALE` | edad < `ttl + max_stale` |
| No existe | 404 | | el origen no tiene la clave o es tombstone |
| Sin servicio | 503 | | origen inalcanzable y sin copia, o ningún borde responde |

Detalle de todos los métodos de cada actor: [`docs/api.md`](docs/api.md).

## 5. Estructura del repositorio

```
common/        mensajes (Response, Change), reloj, arranque de nodos Ray
origin/        origen: SQLite versionado + actor (OriginService)
edge/          borde: cache.py, decide.py, singleflight.py, edge_actor.py
router/        router: policies.py (rendezvous, round-robin), router_actor.py
client/        api.py (CdnClient: el contrato sin Ray), cli.py (smoke, repl, get/put/delete, load),
               local.py (cluster local con inyección de fallos), loadgen.py (carga Zipf)
experiments/   run_phase1.py (fallos) y results/ (CSV y JSON)
tests/         35 pruebas (unitarias, con actores reales y del cliente)
docs/          api.md, diagramas, mapa de dependencias, experimentos, puerta de salida
demo.py        demostración guiada en un solo proceso (usa el cliente)
```

## 6. Probarlo paso a paso (Windows, sin Docker)

Empieza por tu consola normal de Windows; WSL y Docker son respaldo (ver sección 1 de la guía). Todo corre en tu máquina: Ray levanta origen, bordes y router como **procesos separados** dentro de un Ray local.

### Paso 1 · Requisitos

- **Python 3.11 o 3.12** de 64 bits (`python --version`). Evita 3.13 o más nuevos.
- PowerShell o CMD abierto en la carpeta del proyecto (la que contiene `origin`, `edge`, `router`, `client` y `common`).

### Paso 2 · Entorno virtual e instalación

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
python -c "import ray; print(ray.__version__)"
```

Si PowerShell bloquea la activación: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` y vuelve a activar.

### Paso 3 · Tests automáticos

```powershell
python -m pytest -q
```

Tarda entre 1 y 2 minutos. Debe terminar en **`35 passed`**. Cubren versiones y ETag del origen, `HIT`/`MISS`/`REVALIDATED`, `STALE` con partición, `503`, single-flight, rendezvous, failover, matar actores, el cliente y el generador de carga.

### Paso 4 · Recorrido completo

```powershell
python -m client.cli
```

Salida esperada (el borde elegido puede ser `edge-a` o `edge-b`; los PID serán otros):

```
procesos (pid) {'driver': 3906, 'origin': 4068, 'router': 4156, 'edge-a': 4103, 'edge-b': 4130}
router.get #1 200 MISS edge-b 2 b'adios'
router.get #2 200 HIT  edge-b 2 b'adios'
router.get inexistente 404
kill edge-b -> RayActorError
router.get tras el kill 200 MISS edge-a
failover ok: edge-b -> edge-a
dias 1 a 5: ok
```

Lo que debes comprobar: los **cinco PID son distintos** (cada nodo es un proceso propio), `MISS` y luego `HIT` en el **mismo** borde, `404` para la clave inexistente, y tras el kill responde **el otro** borde.

### Paso 5 · Demostración guiada

```powershell
python demo.py
```

Recorre el ciclo de vida de un objeto. Salida esperada:

| Paso | Qué ocurre | Resultado esperado |
| --- | --- | --- |
| 1-2 | Primera y segunda lectura | `MISS`, luego `HIT` |
| 3 | Espera a que caduque el TTL | `REVALIDATED` (el origen contestó 304) |
| 4 | El origen publica una versión nueva | `HIT v1` dentro del TTL; `REVALIDATED v2` después |
| 5 | Se aísla el borde del origen | `STALE` (con ≈ 1 s de latencia por el timeout) y, al curar, `REVALIDATED` |
| 6 | Se mata el borde que sirve | El otro borde responde con `MISS` |

Al final imprime las métricas: en `router` debe verse `failovers: 1` y el borde caído en `down`; en `origen`, pocos `get_200` y `get_304` aunque hubo muchas lecturas (la caché absorbió el resto).

### Paso 6 · Consola interactiva (la forma más cómoda de probar)

```powershell
python -m client.cli repl
```

Levanta origen, 2 bordes y router, y te da una consola. Prueba esta secuencia:

```
cdn> put saludo hola 3 6          # publica con ttl=3 s, max_stale=6 s
cdn> get saludo                   # 200 MISS  edge-?
cdn> get saludo                   # 200 HIT   (mismo borde)
cdn> get no-existe                # 404
cdn> edges                        # caché y contadores de cada borde
cdn> isolate edge-a               # aísla edge-a del origen (partición simulada)
cdn> isolate edge-b
cdn> get saludo                   # pasados ~3 s: 200 STALE (tarda ≈ 2 s: espera el timeout)
cdn> get saludo                   # pasados ~7 s: 503 (ya no hay copia utilizable)
cdn> heal edge-a
cdn> heal edge-b
cdn> get saludo                   # 200 REVALIDATED
cdn> kill edge-a                  # mata el actor
cdn> get saludo                   # lo sirve el otro borde (failover)
cdn> metrics
cdn> quit
```

Comandos: `put KEY VALOR [ttl] [max_stale]`, `get`, `delete`, `metrics`, `edges`, `kill EDGE`, `isolate EDGE`, `heal EDGE`, `help`, `quit`.

### Paso 7 · Generador de carga

```powershell
python -m client.cli load --requests 2000 --keys 100 --concurrency 8
```

Genera lecturas con distribución **Zipf** (pocas claves reciben casi todo el tráfico) mezcladas con escrituras ocasionales. Imprime hit ratio, percentiles de latencia, reparto por borde y **lecturas con versión obsoleta**, y guarda una fila por operación en `experiments/results/load.csv`. Opciones: `--zipf`, `--write-ratio`, `--ttl`, `--max-stale`, `--edges`, `--seed`, `--out`.

### Paso 8 · Usarlo desde tu propio código

```python
from client.api import CdnClient

with CdnClient.local(n_edges=2) as cdn:
    cdn.put("saludo", "hola", ttl=10, max_stale=30)
    r = cdn.get("saludo")
    print(r.status, r.x_cache, r.edge_id, r.body)   # 200 MISS edge-? b'hola'
    print(cdn.get("saludo").x_cache)                # HIT
    print(cdn.get("no-existe").status)              # 404
    print(cdn.metrics()["router"])
```

`CdnClient` es el contrato: no verás actores, handles ni `ObjectRef`. `get` nunca lanza una excepción por fallos del sistema; devuelve `status=503`.

## 7. Experimentos de fallos

```powershell
python -m experiments.run_phase1
```

Tarda cerca de 1 minuto y escribe los datos en `experiments/results/`. Cada escenario crea su propio mundo:

| Escenario | Qué provoca | Archivo |
| --- | --- | --- |
| E1 | Se mata el borde que sirve, con 200 lecturas en curso | `e1_crash_borde.csv` |
| E2 | Partición borde↔origen (ttl 2 s, max_stale 4 s) | `e2_particion.csv` |
| E3 | 50 lecturas concurrentes de una clave fría | `summary.json` |
| E4 | Borde vivo pero lento frente a un router con timeout corto | `e4_borde_lento.csv` |
| E5 | Ray reinicia un actor con estado | `summary.json` |
| E6 | Carga Zipf con escrituras (`python -m client.cli load`) | `e6_carga_zipf.csv`, `e6_carga_zipf_resumen.json` |

Resultados y su lectura: [`docs/fase1_experimentos.md`](docs/fase1_experimentos.md). En resumen: la muerte de un actor se detecta al instante y el cliente no ve errores; la lentitud no se detecta salvo por timeout; un reinicio pierde la caché; y, sin invalidación por push, ≈ 30 % de las lecturas bajo carga con escrituras devolvieron una versión anterior (E6, hit ratio 89,6 %).


## 8. Si algo falla

| Síntoma | Qué hacer |
| --- | --- |
| `ModuleNotFoundError` al ejecutar | Estás fuera de la raíz del proyecto, o no activaste `.venv` |
| Ray se queda colgado en `ray.init()` | `ray stop --force` y reintenta; revisa que el antivirus o firewall no bloqueen `python.exe` ni `raylet.exe` |
| Errores de `raylet` o de puertos en Windows | Ray en Windows nativo es menos estable. Usa **WSL2**: `wsl --install -d Ubuntu`, y dentro de Ubuntu repite el [Paso 2](#paso-2--entorno-virtual-e-instalación) con `python3 -m venv ~/venv`. Copia el proyecto a `~/` para evitar lentitud en `/mnt/c` |
| Aviso `file_system_monitor ... over 95% full` | Poco espacio libre en el disco donde Ray guarda `/tmp/ray`; libera espacio. No afecta a la lógica |
| `test_origin_api.py` falla al importar | Falta `fastapi`/`httpx`: `pip install -r requirements.txt` |
| Docker: el cliente no imprime `ok` | Recrea el origen (paso de repetir la prueba) |
| Docker: un contenedor se cae | `docker ps -a` y `docker logs <nombre>`. Deben aparecer `origin listo`, `edge-a listo`, `router listo` |

## 9. Entrega de la Fase 1

| Artefacto | Dónde |
| --- | --- |
| Prototipo Ray funcional | `origin/`, `edge/`, `router/`, `client/` · `python -m client.cli` (smoke), `repl`, `load` |
| Cliente (contrato sin Ray) | `client/api.py` · [`docs/api.md`](docs/api.md) |
| Diagrama de arquitectura | `docs/arquitectura.svg` (y `.png`), y los diagramas de este README |
| Contrato de comportamiento | secciones 4 de este README y `docs/api.md` |
| Mapa de dependencias del middleware | [`docs/fase1_mapa_dependencias.md`](docs/fase1_mapa_dependencias.md) |
| Experimento inicial | `python -m experiments.run_phase1` · [`docs/fase1_experimentos.md`](docs/fase1_experimentos.md) · `experiments/results/` |
| Puerta de salida | [`docs/fase1_puerta_salida.md`](docs/fase1_puerta_salida.md) |
| Guía completa del proyecto | [`docs/guia_del_proyecto.md`](docs/guia_del_proyecto.md) |

## 10. Límites conocidos

- La **obsolescencia no es cero**: con escrituras concurrentes, ≈ 30 % de las lecturas devolvieron una versión anterior (E6). Solo la acota el TTL.
- Las escrituras (`put`/`delete`) van directamente al origen y no pasan por el router; es el camino de quien publica contenido.
- Hay 2 bordes en las pruebas. El origen guarda el handle de cada borde (`register`), pero **todavía no empuja invalidaciones**: la frescura depende solo de TTL y revalidación.
- La partición se **simula** a nivel de aplicación (`set_blocked`); Ray no ofrece una partición real.
- El borde no recuerda que el origen está caído, así que cada respuesta `STALE` paga el timeout completo.
- La caché no tiene expulsión por tamaño (`edge/eviction.py` está pendiente).

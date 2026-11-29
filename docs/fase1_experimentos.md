# Fase 1 · Experimento inicial

Objetivo: observar qué hace el runtime de Ray ante fallos, lentitud y concurrencia **antes** de retirarlo. Cada escenario crea su propio mundo (origen + bordes + router) y los datos crudos quedan en `experiments/results/`.

```powershell
python -m experiments.run_phase1
```

Entorno de la corrida documentada: Ray 2.60.1, un solo equipo (Linux), todos los actores en procesos distintos del mismo Ray local. Las latencias absolutas dependen de la máquina; lo que importa es el **comportamiento**. Repite la corrida en tu equipo y sustituye las cifras si difieren.

| Escenario | Qué provoca | Evidencia |
| --- | --- | --- |
| E1 | Se mata el borde que sirve, con 200 lecturas en curso | `e1_crash_borde.csv` |
| E2 | Partición borde↔origen con TTL 2 s y max_stale 4 s | `e2_particion.csv` |
| E3 | 50 lecturas concurrentes de una clave fría | `summary.json` |
| E4 | Un borde **vivo pero lento** frente a un router con timeout corto | `e4_borde_lento.csv` |
| E5 | Ray reinicia un actor con estado (`max_restarts=1`) | `summary.json` |
| E6 | Carga Zipf con escrituras ocasionales (`python -m client.cli load`) | `e6_carga_zipf.csv`, `e6_carga_zipf_resumen.json` |

## E1 · Crash de un borde bajo carga

| Medida | Valor |
| --- | --- |
| Peticiones | 200 (kill en la 100) |
| Errores vistos por el cliente | **0** |
| Primera petición tras el kill | 25 ms, `MISS` en `edge-b` |
| Mediana de latencia antes / después | 3,74 ms / 3,74 ms |
| Lecturas posteriores | 99 `HIT` + 1 `MISS` |
| Failovers del router | 1 |
| Coste en el origen | 1 `get_200` extra (el borde de relevo estaba frío) |

Lectura: Ray señala la muerte de un actor **de inmediato** (`RayActorError`), sin esperar timeout. El router lo trata como fallo, reintenta en el siguiente borde y aparta al caído. El coste real del fallo es un MISS, no un error.

## E2 · Partición borde↔origen

| Medida | Valor |
| --- | --- |
| Primer `STALE` | a los 2,0 s (al caducar el TTL) |
| Primer `503` | a los 5,0 s |
| Latencia de cada respuesta `STALE` | ≈ 1008 ms (el timeout al origen) |
| Tras curar la partición | `REVALIDATED` |

Lecturas importantes:

1. **Cada respuesta STALE paga el timeout completo.** El borde no recuerda que el origen está caído, así que reintenta en cada petición. Es una decisión de *mi código*, no de Ray.
2. **El límite `ttl + max_stale` (6 s) se evalúa después de esperar el timeout.** Una petición que empieza con edad 5,0 s termina con 6,0 s y recibe 503. La ventana efectiva es `ttl + max_stale − timeout`.

## E3 · Concurrencia sobre clave fría (single-flight)

| Origen | Peticiones | Llamadas al origen | Coalescidas | HIT | Total |
| --- | --- | --- | --- | --- | --- |
| Rápido | 50 | **1** | 9 | 40 | 55 ms |
| Lento (400 ms) | 50 | **1** | 49 | 0 | 428 ms |

Con origen rápido, parte de las peticiones llegan cuando la copia ya está guardada y se sirven como HIT. Con origen lento todas esperan a la primera. En ambos casos el origen recibe **una** sola consulta. El actor `async` con `max_concurrency=1000` es lo que permite que las peticiones se intercalen; sin ese argumento se atenderían en serie.

## E4 · Borde lento, no muerto

El `edge-a` está vivo pero su origen está aislado y tarda 3 s en rendirse; el router tiene timeout de 1 s.

| Medida | Valor |
| --- | --- |
| Primera petición | 1036 ms (el timeout del router), servida por `edge-b` |
| Siguientes peticiones | ≈ 6 ms (el router ya aparta a `edge-a`) |
| Estado real de `edge-a` | `CONNECTED` (vivo) |
| `edge-a` en `down` del router | sí |

Lectura: un fallo **por parada** se detecta al instante, pero uno **por lentitud** solo se detecta por timeout, y el router no puede distinguir "lento" de "caído". Aquí lo trató como caído (falso positivo) y lo mantuvo apartado durante el `cooldown`. Es el comportamiento típico de un sistema basado en timeouts.

## E5 · Reinicio de un actor con estado

| Medida | Valor |
| --- | --- |
| Antes del kill | `HIT` |
| Primer error visto | `ActorUnavailableError` (no `RayActorError` a secas) |
| Tras el reinicio | **`MISS`**: la caché se perdió |
| Tiempo hasta responder otra vez | 1,17 s |

Lectura: con `max_restarts=1` Ray recrea el actor y el **handle sigue siendo válido**, pero el estado en memoria no se recupera. Además, Ray avisa en el log de que, con `max_restarts > 0`, los argumentos del constructor viven en el object store: si se pierden, el reinicio falla. Aquí el borde recibe el handle del origen como argumento, así que ese riesgo es real.
`ActorUnavailableError` es subclase de `RayActorError`, por lo que el router ya la captura.

## E6 · Carga Zipf con escrituras ocasionales

```powershell
python -m client.cli load --requests 3000 --keys 200 --concurrency 8 --write-ratio 0.02 --ttl 5 --max-stale 10 --out experiments/results/e6_carga_zipf.csv
```

Pocas claves reciben la mayoría de las lecturas (Zipf, s = 1,1), 2 bordes, TTL 5 s, 8 clientes concurrentes.

| Medida | Valor |
| --- | --- |
| Operaciones | 3000 (2943 lecturas, 57 escrituras) |
| Errores 503 / 404 | 0 / 0 |
| Resultado de las lecturas | 2637 `HIT`, 114 `REVALIDATED`, 192 `MISS` |
| Hit ratio | 89,6 % |
| Servidas sin traer el cuerpo completo (HIT + REVALIDATED) | 93,5 % |
| Latencia p50 / p95 / p99 | 23,6 / 37,3 / 48,0 ms |
| Reparto por borde | edge-a 1135, edge-b 1808 |
| **Lecturas con versión más vieja que la última publicada** | **881 (≈ 30 %)** |

Lecturas importantes:

1. **La caché funciona:** casi 9 de cada 10 lecturas no tocan el origen.
2. **El reparto no es uniforme:** rendezvous fija cada clave a un borde, y con Zipf las claves calientes cargan más a uno (edge-b recibe ≈ 61 %).
3. **Obsolescencia medida:** sin invalidación por push, un borde puede seguir sirviendo la versión anterior hasta que caduque el TTL. El ≈ 30 % es alto porque las escrituras también siguen Zipf y caen sobre las claves más leídas. La obsolescencia está acotada por `ttl`, pero **no es cero**; esta es la razón de implementar la invalidación en la versión siguiente.
4. **La cifra es una estimación:** con 8 clientes concurrentes, "última versión conocida" se toma al empezar cada operación, así que parte de lo contado puede ser una carrera legítima y no un fallo de frescura.

## Conclusión del experimento

Lo que Ray da gratis: aislamiento por proceso, entrega de mensajes, **detección inmediata de muerte**, reinicio opcional y handles estables.
Lo que **no** da y tuve que programar: detección de lentitud, failover, semántica de reintento, límite de frescura, memoria del fallo (circuit breaker) y recuperación del estado. Tampoco da coherencia entre copias: sin invalidación explícita, E6 mide una obsolescencia de ≈ 30 %.

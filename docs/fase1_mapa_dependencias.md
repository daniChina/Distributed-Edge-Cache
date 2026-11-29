# Fase 1 · Mapa de dependencias del middleware

Para cada requisito distribuido: qué lo proporciona hoy (Ray o mi código), la evidencia observada y la pregunta que debe resolver el rediseño nativo. Las referencias E1–E5 son de `docs/fase1_experimentos.md`.

| Requisito | Mecanismo en Fase 1 | Evidencia | Pregunta para el rediseño nativo |
| --- | --- | --- | --- |
| Ejecución remota | Llamadas a métodos de actor (`actor.metodo.remote()`). No se usan tasks. El cliente (`client/api.py`) las encapsula | Todas las operaciones del contrato | ¿Qué protocolo explícito de petición/respuesta hace falta (framing, serialización de `Response`, id de petición, timeouts)? |
| Worker con estado | Actores `Origin`, `Edge` y `Router`; cada uno posee su estado dentro de su proceso | E5: el estado de un borde reiniciado se pierde | ¿Qué proceso posee cada estado y cómo se recupera? El origen puede reconstruirse desde SQLite; el borde arranca frío y puede resincronizar con `changes(since)` |
| Scheduling | Runtime de Ray. Cada actor se fija a su contenedor con un recurso lógico (`{edge_a: 1}`) | No hay scheduling dinámico en uso | ¿Hace falta scheduling dinámico? Probablemente no: la ubicación es estática por rol y el reparto de peticiones lo hace el router (rendezvous) |
| Resultado remoto | `ObjectRef` esperado con `await`; el `Response` viaja por el object store | `get` devuelve `Response` de forma síncrona | ¿Basta correlación petición/respuesta por conexión o id de petición? No hace falta job ID ni result store: las lecturas son síncronas |
| Membresía | Head/GCS con registro de actores con nombre (namespace `p20`). El router recibe sus bordes por `EDGES` o `add_edge`; el borde se registra en el origen | Los nodos se localizan por nombre | ¿Bootstrap estático, registro, gossip, DHT o coordinador? Con 2–3 bordes bastan bootstrap estático + registro; hay que decidir cómo se entera el router de un borde nuevo |
| Detección de fallos | Ray: muerte → `RayActorError` inmediato. Lentitud: solo mi timeout | E1: 25 ms hasta el failover. E4: 1036 ms por timeout y falso positivo | ¿Heartbeats, timeouts o ambos? ¿Qué tolerancia a falsos positivos y cuánto dura el cooldown? |
| Reintento | Ray **no** reintenta llamadas a actores por defecto. El reintento lo hace mi router (siguiente borde) y el borde (STALE) | E1: 0 errores al cliente. E5: `ActorUnavailableError` durante el reinicio | ¿Cuál es la semántica real? Las lecturas son idempotentes y se pueden reintentar; `put` y `delete` no deben reintentarse sin identificador de operación |
| Recursos | Recurso lógico por nodo, `--object-store-memory`, `--shm-size`, `max_concurrency=1000` | E3: la concurrencia del actor es necesaria para el single-flight | ¿Qué restricciones importan? Memoria de caché por borde (expulsión en bytes, pendiente) y concurrencia por nodo; el object store de Ray deja de existir |
| Partición | **Ray no la ofrece.** Se simula a nivel de aplicación con `set_blocked` | E2: STALE y luego 503 | ¿Cómo se inyecta una partición real en la versión nativa (bloqueo de puertos, proxy de fallos)? |
| Persistencia | Mi código: SQLite en un volumen de Docker | El origen conserva versiones y log | ¿Qué garantías de durabilidad y de orden del log de cambios se exigen al origen? |
| Coherencia entre copias | **Ninguno.** Ray no la ofrece; solo TTL y revalidación de mi código | E6: ≈ 30 % de lecturas con versión anterior | ¿Invalidación por push, por log de cambios (`changes(since)`) o solo TTL? ¿Qué obsolescencia máxima se tolera? |
| Observabilidad | Mi código: `health()`, `metrics()` y los campos `x_cache`, `edge_id`, `age` de `Response`. Dashboard de Ray desactivado | Contadores en E1–E5 | ¿Qué evidencia debe exponer la versión nativa? Como mínimo: resultado por petición, edad de la copia, contadores por borde, fallos detectados y su causa |

## Qué viene de Ray y qué de mi código

**De Ray:** aislamiento por proceso, transporte de mensajes, registro de actores por nombre, ubicación, detección de muerte, reinicio opcional, serialización de objetos.

**De mi código:** versionado y ETag, TTL y revalidación, límite de obsolescencia (`max_stale`), single-flight, política de selección de borde, failover, cooldown, simulación de partición, métricas.

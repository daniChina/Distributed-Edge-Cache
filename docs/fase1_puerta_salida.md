# Fase 1 · Puerta de salida

## 1. ¿Qué problema resuelve la aplicación?

Una mini-CDN. Un **origen** guarda la verdad (objetos versionados), varios **bordes** guardan copias para responder rápido y un **router** decide a qué borde va cada petición. El cliente solo lee a través del router; nunca llega al origen.

## 2. ¿Qué comportamiento externo debe sobrevivir al rediseño?

El contrato de `docs/api.md`, expuesto por el cliente `client/api.py` (`get`, `put`, `delete`, `metrics`), sin handles ni `ObjectRef`:

- Resultados `HIT`, `MISS`, `REVALIDATED`, `STALE`, `404` y `503`, con versión, ETag y edad.
- Una copia nunca se sirve con edad ≥ `ttl + max_stale`.
- Para una clave fría, peticiones concurrentes producen **una** sola consulta al origen.
- Las lecturas de una misma clave van al mismo borde mientras esté vivo, y pasan a otro si falla.
- Si un borde cae, el cliente no ve error mientras quede otro borde utilizable.
- El router no tiene acceso al origen.
- El origen versiona de 1 en 1 y los borrados dejan tombstone.

## 3. ¿Qué comportamiento viene de mi código?

Versionado y ETag; TTL, revalidación y límite `max_stale`; single-flight; selección de borde (rendezvous y round-robin); failover y cooldown; simulación de partición; contadores. Ninguna de esas reglas depende de Ray.

## 4. ¿Qué comportamiento viene de Ray?

Aislamiento por proceso entre nodos; mensajería (`.remote()` y `await`); localización de actores por nombre; fijación de un actor a su nodo mediante recursos lógicos; detección inmediata de la muerte de un actor; reinicio opcional con handle estable; serialización y transporte de `Response`. Detalle en `docs/fase1_mapa_dependencias.md`.

## 5. ¿Qué semántica de fallo observé en vez de asumir?

Medido en `docs/fase1_experimentos.md`:

- **Muerte de un actor:** Ray lo notifica al instante (25 ms hasta el failover en E1) y el cliente no vio ningún error. El coste fue un MISS adicional en el origen.
- **Lentitud:** Ray no la detecta. Solo el timeout lo hace, sin distinguir "lento" de "caído": en E4 el router apartó a un borde vivo (falso positivo) y la primera petición costó 1036 ms.
- **Partición:** Ray no la modela. En E2, cada respuesta `STALE` paga el timeout completo (≈ 1 s) porque el borde no recuerda que el origen está caído, y el límite `ttl + max_stale` se evalúa tras esperar ese timeout, así que la ventana efectiva es menor de lo configurado.
- **Reinicio:** con `max_restarts` Ray recrea el actor pero el estado en memoria se pierde (E5, `MISS` tras el reinicio) y durante la recuperación aparece `ActorUnavailableError`.
- **Reintento:** Ray no reintenta llamadas por su cuenta; el reintento es decisión de mi código.
- **Coherencia entre copias:** Ray no la da. Con carga Zipf y escrituras (E6), ≈ 30 % de las lecturas devolvieron una versión anterior a la última publicada: la obsolescencia está acotada por el TTL pero no es nula, porque aún no hay invalidación por push.

### Límites de esta evidencia

- Las corridas se hicieron en un solo equipo con Ray local, no en contenedores separados.
- Solo hay 2 bordes, y la invalidación por push del origen todavía no existe: la frescura depende solo de TTL y revalidación.
- Las cifras absolutas de latencia dependen de la máquina; repite `python -m experiments.run_phase1` en tu entorno.

## Contrato congelado

Desde este punto, el contrato de lectura de `docs/api.md` se considera **congelado**. Cualquier cambio posterior debe justificarse por escrito.

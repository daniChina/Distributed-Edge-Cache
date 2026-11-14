# Contratos de API (P20)

Acordar en equipo antes de escribir código de los demás servicios.

## Origen (:8000)
| Endpoint | Función |
|---|---|
| `GET /objects/{key}` | 200 + `ETag`, `X-Version`, `X-TTL`, `X-Max-Stale`, `Cache-Control: max-age`; 304 con `If-None-Match`; 404 si no existe o tombstone (con `X-Version`) |
| `PUT /objects/{key}?ttl=N&max_stale=M` | Admin (`X-Admin-Token`). Respuesta `{key, version, seq}` |
| `DELETE /objects/{key}` | Admin. Tombstone versionado. `{key, version, seq, deleted}` |
| `GET /changes?since=N&limit=1000` | `{entries:[{seq,key,version,deleted}], last_seq, min_seq, full_resync}` |
| `POST /edges/register` | `{edge_id, url}` -> `{ok, last_seq}` |
| `GET /health`, `GET /metrics` | JSON |

## Borde (:8000 interno, 9001... publicado)
| Endpoint | Función |
|---|---|
| `GET /content/{key}` | HIT / MISS / REVALIDATED / STALE, o 503 con `Retry-After` |
| `POST /_internal/invalidate` | `{key, version, seq, deleted}`; idempotente |
| `POST /_internal/fault` | `{drop_invalidations: true}` |

## Router (:8080)
`GET /content/{key}` -> elige borde, reenvía, añade `X-Edge-Id` y `X-Router-Policy`.

## Cabeceras de diagnóstico
`X-Cache` (HIT|MISS|REVALIDATED|STALE), `X-Version`, `Age`, `X-Edge-Id`, `X-Stale-Reason`.

## Formato de log
`servicio NIVEL event=<evento> key=<clave> ...`

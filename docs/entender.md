`python -m client.cli` levantó un cluster local (origen, dos bordes y router) y recorrió el camino completo de una lectura. Terminó bien: la última línea, `dias 1 a 5: ok`, significa que todas las comprobaciones internas pasaron.

**Los actores están vivos y en procesos distintos.** Las tres primeras líneas son la respuesta de `health`. El origen, `edge-a`, `edge-b` y el router contestaron. Después imprime el PID de cada uno, incluido el del programa que lanzaste (`driver`: 23300). Los cinco números son distintos, así que cada actor corre en su propio proceso. Si dos hubieran compartido proceso, el programa habría impreso `FALLÓ` y se habría detenido.

**El origen guarda, versiona y revalida.** El primer `put` publica `obj-1` con cuerpo `hola`. `version: 1` es la versión del objeto; `seq: 1` es su puesto en el log de cambios. El `get` siguiente va directo al origen (todavía no pasa por el router) y devuelve `200`, la versión 1, el ETag `"1-b221d9dbb083a7f3"` y el cuerpo `b'hola'`. El ETag es una huella de esa versión. `get-etag 304 1` repite la lectura enviando ese ETag: el origen responde 304, “no ha cambiado”, y no reenvía el cuerpo. Eso es la revalidación.

El segundo `put` sustituye el cuerpo por `adios` y pasa a versión 2, secuencia 2. `changes` es el log desde el principio. Cada tupla es `(secuencia, clave, versión, borrado)`:

- `(1, 'obj-1', 1, False)` — se creó la versión 1
- `(2, 'obj-1', 2, False)` — se publicó la versión 2

`False` quiere decir que ninguna de las dos entradas es un borrado.

**La lectura del cliente pasa solo por el router.** A partir de aquí ya no se llama al origen a mano.

- `router.get #1 200 MISS edge-b 2 b'adios'`: el router eligió `edge-b` con la política rendezvous. Ese borde no tenía copia (`MISS`), la pidió al origen y devolvió la versión vigente, la 2, con cuerpo `adios`. El `hola` de la versión 1 ya no se sirve.
- `router.get #2 200 HIT edge-b 2 b'adios'`: la misma clave vuelve al mismo borde y sale de su caché (`HIT`), sin ir al origen.
- `router.get inexistente 404`: `no-existe` no está en el origen, así que la respuesta es 404.

**Matar un borde no tumba al resto, y la lectura salta al otro.** `kill edge-b -> RayActorError` es el resultado esperado. El programa mata el actor que acaba de servir la clave y reintenta `health` hasta que Ray responde que ese actor ya no existe. El origen sigue devolviendo `200`, versión 2, `adios`. El router sigue en `ok`. El fallo de `edge-b` queda aislado.

Las tres líneas de `(raylet)` salen de Ray, no del escenario. Al morir el proceso de `edge-b`, el raylet intenta imprimir su pila en C y en Windows no tiene con qué leerla (`cannot get C stack on this system`). El escenario sigue y la siguiente lectura funciona.

`router.get tras el kill 200 MISS edge-a` es el failover. El router intenta otra vez `edge-b`, ve que no responde, lo aparta y pide la clave a `edge-a`. Ese borde nunca la había guardado, por eso es `MISS`: va al origen y trae `adios`. `failover ok: edge-b -> edge-a` confirma que la respuesta llegó de un borde distinto al que se mató, con el cuerpo correcto.

**El resumen del router cuadra con esas cuatro lecturas.**

| Campo | Valor | Qué cuenta |
| --- | --- | --- |
| `requests` | 4 | las dos primeras, la inexistente y la de después del kill |
| `served_by` | `edge-b`: 3, `edge-a`: 1 | las tres primeras las cerró `edge-b` (el 404 también); la última, `edge-a` |
| `failovers` | 1 | en la última, el primer borde falló y se probó el segundo |
| `down` | `['edge-b']` | `edge-b` queda apartado durante el cooldown (5 s) para no esperar su timeout en cada petición |
| `unavailable` | 0 | ninguna lectura acabó en 503 |
| `edges` | los dos | el router sigue conociendo a `edge-b` aunque esté muerto; `down` es lo que lo aparta |

La corrida que viste sí va entera por Ray. Cada línea es una llamada a un actor (`origin`, `edge-a`, `edge-b` o `router`) con `metodo.remote()` y `ray.get`. Matar `edge-b` es `ray.kill`, y el `RayActorError` lo produce Ray cuando ese proceso ya no existe. No hay HTTP en ese recorrido.

Lo que hace el sistema se reparte así.

**Ray aporta el medio.** Levanta un proceso por actor, lleva la llamada y la respuesta (`Response`) de un proceso a otro, localiza a los actores y avisa enseguida si uno murió. También serializa los objetos. El router no reintenta por su cuenta: Ray, por defecto, no reintenta una llamada a un actor.

**El comportamiento de la CDN está en el código del proyecto.** La versión y el `seq`, el ETag y el 304, el log `changes`, el `MISS`/`HIT`, elegir `edge-b` con rendezvous, pasar a `edge-a` cuando el primero no responde, apartarlo durante el cooldown y los contadores de `metrics` son `origin/`, `edge/` y `router/`. La caché, el TTL y el single-flight viven en el borde. SQLite, en el origen, guarda las versiones y el log. Ray no sabe qué es un HIT ni qué es un failover.

Por eso el mismo escenario puede rehacerse sin Ray: haría falta otro transporte para la petición y la respuesta, y otra forma de notar que un borde murió. La política, la caché y el versionado se quedarían.
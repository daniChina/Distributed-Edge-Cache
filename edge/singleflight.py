"""Single-flight: una consulta al origen por clave fría.

Si N peticiones concurrentes piden la misma clave y ninguna tiene copia,
solo la primera viaja al origen; las demás esperan su resultado.
"""
import asyncio


class SingleFlight:
    def __init__(self):
        self._inflight: dict[str, asyncio.Future] = {}
        self.coalesced = 0  # peticiones que no viajaron al origen

    async def do(self, key: str, fn):
        """Ejecuta `await fn()` una sola vez por clave mientras esté en vuelo."""
        pending = self._inflight.get(key)
        if pending is not None:
            self.coalesced += 1
            return await asyncio.shield(pending)
        fut = asyncio.get_running_loop().create_future()
        self._inflight[key] = fut
        try:
            result = await fn()
            fut.set_result(result)
            return result
        except BaseException as exc:
            fut.set_exception(exc)
            fut.exception()  # marcar como consumida si nadie más espera
            raise
        finally:
            self._inflight.pop(key, None)

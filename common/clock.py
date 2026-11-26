"""Reloj monotónico inyectable. El origen no lo usa: las versiones son un contador."""
import time


class Clock:
    def now(self) -> float:
        return time.monotonic()


class FakeClock:
    """Reloj detenido para pruebas de TTL. Se adelanta a mano, sin sleep."""

    def __init__(self, start: float = 0.0):
        self._now = start

    def now(self) -> float:
        return self._now

    def advance(self, seconds: float) -> float:
        self._now += seconds
        return self._now

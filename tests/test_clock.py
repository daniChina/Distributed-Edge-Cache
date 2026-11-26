"""El reloj falso no duerme. Sirve a partir del día 3, y queda listo el día 1."""
from common.clock import Clock, FakeClock


def test_fake_clock_advances_only_when_asked():
    clock = FakeClock()
    assert clock.now() == 0
    clock.advance(10)
    assert clock.now() == 10


def test_clock_is_monotonic():
    clock = Clock()
    assert clock.now() <= clock.now()

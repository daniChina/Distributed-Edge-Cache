"""Política de obsolescencia. Función pura, sin red ni reloj propio."""
from edge.cache import Entry

FRESH = "fresh"            # servir como HIT
REVALIDATE = "revalidate"  # caducada pero dentro de ventana: preguntar al origen
MISS = "miss"              # sin copia o fuera de toda ventana: traer del origen


def decide(entry: Entry | None, now: float) -> str:
    if entry is None:
        return MISS
    if entry.is_fresh(now):
        return FRESH
    return REVALIDATE


def can_fall_back_to_stale(entry: Entry | None, now: float) -> bool:
    """Con el origen inalcanzable, ¿se puede servir esta copia como STALE?"""
    return entry is not None and entry.can_serve_stale(now)

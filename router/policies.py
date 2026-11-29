"""Selección de borde: rendezvous (HRW) y round-robin. Funciones puras.

Ambas devuelven los bordes en orden de preferencia: el primero es el
destino y el resto, el orden de failover.
"""
import hashlib
import itertools


def _score(key: str, edge_id: str) -> int:
    digest = hashlib.sha256(f"{edge_id}|{key}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def rendezvous(key: str, edge_ids: list[str]) -> list[str]:
    """Una misma clave cae siempre en el mismo borde mientras esté vivo;
    si un borde desaparece solo se mueven las claves que tenía."""
    return sorted(edge_ids, key=lambda e: _score(key, e), reverse=True)


class RoundRobin:
    def __init__(self):
        self._counter = itertools.count()

    def order(self, key: str, edge_ids: list[str]) -> list[str]:
        if not edge_ids:
            return []
        start = next(self._counter) % len(edge_ids)
        return edge_ids[start:] + edge_ids[:start]

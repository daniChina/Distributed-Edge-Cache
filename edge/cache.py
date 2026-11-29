"""Caché del borde. Guarda copias con el instante de su última validación."""
from dataclasses import dataclass


@dataclass
class Entry:
    body: bytes
    version: int
    etag: str
    validated: float  # instante (reloj del borde) en que se confirmó con el origen
    ttl: float
    max_stale: float

    def age(self, now: float) -> float:
        return now - self.validated

    def is_fresh(self, now: float) -> bool:
        return self.age(now) < self.ttl

    def can_serve_stale(self, now: float) -> bool:
        return self.age(now) < self.ttl + self.max_stale


class Cache:
    def __init__(self):
        self._data: dict[str, Entry] = {}

    def get(self, key: str) -> Entry | None:
        return self._data.get(key)

    def put(self, key: str, entry: Entry) -> None:
        self._data[key] = entry

    def drop(self, key: str) -> None:
        self._data.pop(key, None)

    def keys(self) -> list[str]:
        return sorted(self._data)

    def __len__(self) -> int:
        return len(self._data)

"""Partición simulada, a nivel de aplicación.

Un nodo no corta una red real. Guarda los nombres de los destinos
inalcanzables y, cuando tenga que llamarlos, esperará el timeout.
Para que la partición sea simétrica, origen y borde se bloquean los dos.
Esa consulta entra en uso cuando el borde llame al origen
y cuando el origen empuje invalidaciones.
"""


def is_blocked(blocked: set[str], target: str) -> bool:
    return target in blocked

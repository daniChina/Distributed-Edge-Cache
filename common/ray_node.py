"""Arranque de un nodo Ray dentro de su contenedor.

El origen crea el cluster. El borde, el router y el cliente se unen a él.
El actor de cada nodo queda fijado a ese contenedor con un recurso propio,
así Ray no lo coloca en otro nodo.
"""
import json
import os
import socket
import subprocess
import time

NAMESPACE = "p20"
OBJECT_STORE_BYTES = "134217728"


def node_ip() -> str:
    override = os.environ.get("NODE_IP", "").strip()
    if override:
        return override
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    finally:
        sock.close()


def resource_name(node_id: str) -> str:
    safe = "".join(ch if ch.isalnum() else "_" for ch in node_id)
    if not safe:
        raise SystemExit(f"nombre de nodo inválido: {node_id!r}")
    return safe


def _ray_cmd(args: list[str], *, head: bool) -> list[str]:
    cmd = [
        "ray",
        "start",
        *args,
        "--object-store-memory",
        OBJECT_STORE_BYTES,
        "--disable-usage-stats",
    ]
    # Ray rechaza --include-dashboard en un nodo que no es el head.
    if head:
        cmd.extend(["--include-dashboard", "false"])
    return cmd


def start_head(resource: str) -> str:
    ip = node_ip()
    cmd = _ray_cmd(
        [
            "--head",
            "--node-ip-address",
            ip,
            "--port",
            "6379",
            "--resources",
            json.dumps({resource: 1}),
        ],
        head=True,
    )
    print(" ".join(cmd), flush=True)
    subprocess.check_call(cmd)
    print(f"cluster en {ip}:6379", flush=True)
    return ip


def wait_port(host: str, port: int, attempts: int = 60) -> None:
    for _ in range(attempts):
        try:
            with socket.create_connection((host, port), timeout=2):
                return
        except OSError:
            time.sleep(1)
    raise SystemExit(f"no hay cluster en {host}:{port}")


def start_worker(head: str, resource: str | None = None, quiet: bool = False) -> str:
    host, _, port = head.partition(":")
    wait_port(host, int(port or "6379"))
    ip = node_ip()
    args = ["--address", head, "--node-ip-address", ip]
    if resource:
        args.extend(["--resources", json.dumps({resource: 1})])
    cmd = _ray_cmd(args, head=False)
    last = ""
    for attempt in range(1, 31):
        result = subprocess.run(cmd, capture_output=True, text=True)
        last = (result.stdout or "") + (result.stderr or "")
        if result.returncode == 0:
            if not quiet:
                print(f"unido a {head} como {ip}", flush=True)
            return ip
        tail = last.strip().splitlines()[-1] if last.strip() else ""
        if not quiet:
            print(f"ray start intento {attempt} falló {tail}", flush=True)
        time.sleep(2)
    print(last, flush=True)
    raise SystemExit(f"no se pudo unir a {head}")


def init_driver() -> None:
    import ray

    last: Exception | None = None
    for _ in range(30):
        try:
            if not ray.is_initialized():
                ray.init(address="auto", namespace=NAMESPACE, logging_level="ERROR")
            return
        except Exception as exc:
            last = exc
            time.sleep(1)
    raise SystemExit(f"ray.init falló: {last}")


def wait_actor(name: str, attempts: int = 60):
    import ray

    last: Exception | None = None
    for _ in range(attempts):
        try:
            return ray.get_actor(name, namespace=NAMESPACE)
        except ValueError as exc:
            last = exc
            time.sleep(1)
    raise SystemExit(f"no aparece el actor {name} ({last})")


def spawn(cls, name: str, resource: str, *args):
    """Crea el actor con nombre en este nodo y espera a que responda."""
    import ray

    try:
        old = ray.get_actor(name, namespace=NAMESPACE)
    except ValueError:
        old = None
    if old is not None:
        ray.kill(old)
        for _ in range(40):
            try:
                ray.get_actor(name, namespace=NAMESPACE)
            except ValueError:
                break
            time.sleep(0.25)

    handle = cls.options(
        name=name,
        lifetime="detached",
        namespace=NAMESPACE,
        resources={resource: 1},
    ).remote(*args)
    return ray.get(handle.health.remote(), timeout=60)


def mark_ready(label: str, health) -> None:
    with open("/tmp/p20-ready", "w", encoding="utf-8") as handle:
        handle.write(label + "\n")
    print(f"{label} listo {health}", flush=True)


def serve_until_stopped() -> None:
    import signal

    stop = False

    def _stop(*_args):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    while not stop:
        time.sleep(1)

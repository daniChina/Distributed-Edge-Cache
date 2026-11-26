# P20 · Caché de borde y CDN

Origen versionado, borde y router como actores de Ray. Cada tipo de nodo tiene su Dockerfile y se arranca a mano con `docker run`. No hay Docker Compose.

| Imagen | Dockerfile | Qué es |
| --- | --- | --- |
| `p20-origin` | `origin/Dockerfile` | Head del cluster y actor `origin`. Guarda SQLite en `/data/origin.db`. |
| `p20-edge` | `edge/Dockerfile` | Actor de un borde. La misma imagen sirve para varios bordes; los distingue `EDGE_ID`. |
| `p20-router` | `router/Dockerfile` | Actor `router`. No recibe el handle del origen. |

Los contenedores comparten una red de Docker para que Ray pueda hablar entre procesos. La regla de las dos redes sigue en el código: el router no guarda el handle del origen, así que el cliente no lee la fuente de verdad directamente.

Hace falta Docker Desktop en marcha. Los comandos se ejecutan en PowerShell, desde la raíz del repositorio (la carpeta donde están `origin`, `edge`, `router`, `client` y `common`).

La primera construcción descarga Ray y puede tardar varios minutos por imagen.

## 1. Red

```powershell
docker network create p20
```

Si Docker responde que la red ya existe, sigue con el paso 2.

## 2. Construir las tres imágenes

```powershell
docker build -f origin/Dockerfile -t p20-origin .
docker build -f edge/Dockerfile -t p20-edge .
docker build -f router/Dockerfile -t p20-router .
```

El punto final es el contexto: la raíz del repositorio. Sin ese punto, el build no ve `common/` ni `requirements.txt`.

## 3. Volumen del origen

```powershell
docker volume create p20-origin-data
```

Ahí vive `origin.db`. Al arrancar, el origen borra ese fichero (`RESET_DB=1`) para que el primer `put` sea la versión 1.

## 4. Arrancar el origen

```powershell
docker run -d --name origin --hostname origin --network p20 --shm-size=512m -v p20-origin-data:/data p20-origin
```

`--shm-size` es obligatorio: Ray guarda objetos en memoria compartida y el valor por defecto de Docker no le alcanza.

Espera a que el actor esté vivo. En los logs tiene que aparecer `origin listo`:

```powershell
docker logs -f origin
```

Corta el seguimiento con Ctrl+C cuando veas esa línea. El contenedor sigue en segundo plano.

## 5. Arrancar el borde y el router

```powershell
docker run -d --name edge-a --hostname edge-a --network p20 --shm-size=512m -e EDGE_ID=edge-a p20-edge
docker run -d --name router --hostname router --network p20 --shm-size=512m p20-router
```

Comprueba las dos líneas de listo:

```powershell
docker logs edge-a
docker logs router
```

Tienen que terminar en `edge-a listo` y `router listo`. Si el borde arrancó antes de que el origen abriera el puerto 6379, reintenta solo durante un minuto.

Otro borde usa la misma imagen y otro nombre:

```powershell
docker run -d --name edge-b --hostname edge-b --network p20 --shm-size=512m -e EDGE_ID=edge-b p20-edge
```

La prueba de los días 1 y 2 solo usa `edge-a`.

## 6. Correr la prueba

```powershell
docker run --rm --network p20 --shm-size=512m -e RAY_HEAD=origin:6379 --entrypoint python p20-origin -m client.cli
```

Ese contenedor no es un nodo: usa la imagen del origen solo para ejecutar el driver, se une al cluster, llama a los tres actores y termina. La salida acaba en `dias 1 y 2: ok`. Qué significa cada línea está en `docs/Salida de client.cli.md`.

Esa prueba mata el actor `edge-a`. El contenedor del borde sigue encendido, pero el actor ya no responde. El origen y el router siguen vivos: es justo lo que demuestra el día 1.

## 7. Parar y volver a probar

```powershell
docker rm -f origin edge-a router
```

Luego repite los pasos 4, 5 y 6. Hay que recrear el origen: si no, el primer `put` ya no es la versión 1 y el cliente no imprime `ok`. La red, las imágenes y el volumen se reutilizan.

Para borrar también la red y el volumen:

```powershell
docker network rm p20
docker volume rm p20-origin-data
```

## Si un contenedor se cae

```powershell
docker ps -a
docker logs origin
docker logs edge-a
docker logs router
```

`origin listo`, `edge-a listo` o `router listo` indican que ese actor ya respondió a `health`. Si no aparece, el fallo está más arriba en el mismo log: el head no arrancó, o el nodo no pudo unirse a `origin:6379`.

## Sin Docker

Las pruebas unitarias y el mismo recorrido en un solo proceso:

```powershell
.venv\Scripts\Activate.ps1
python -m pytest -q
python -m client.cli
```

`python -m client.cli` sin `--address` crea los tres actores dentro de un Ray local y borra `data/origin.db`. En Windows nativo Ray a veces no levanta; los contenedores evitan ese problema porque corren Linux.

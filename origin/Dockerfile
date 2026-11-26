# Nodo origen. También es el head del cluster Ray.
# El contexto de build es la raíz del repositorio, no esta carpeta.
FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PYTHONDONTWRITEBYTECODE=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates tini \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
# trusted-host: en esta máquina Avast intercepta HTTPS y pip no reconoce su certificado.
RUN pip install --no-cache-dir \
    --trusted-host pypi.org \
    --trusted-host files.pythonhosted.org \
    -r requirements.txt \
    && python -c "import pathlib, site; pathlib.Path(site.getsitepackages()[0], 'p20.pth').write_text('/app\n')"

COPY common ./common
COPY origin ./origin
COPY edge ./edge
COPY router ./router
COPY client ./client

ENV DB_PATH=/data/origin.db \
    RESET_DB=1
RUN mkdir -p /data
EXPOSE 6379
ENTRYPOINT ["tini", "--"]
CMD ["python", "-m", "origin.serve"]

# DATA ENGINEERING - CAPSTONE REALTIME
# Imagen de los servicios Python del pipeline (perfil Compose "pipeline"):
# - ingest-consumer: consumidor continuo Kinesis -> PostgreSQL
# - mv-refresh:      refresco periodico de analytics.mv_transactions
#
# Contexto de construccion: raiz del repositorio, acotado por la lista blanca
# docker/pipeline/Dockerfile.dockerignore (solo requirements.txt, el contrato
# comun y los dos scripts). Nunca entran .env, credenciales, estados ni .venv.
# Las credenciales llegan en tiempo de ejecucion desde Compose.

# Python 3.13.7 (misma version que el entorno local), fijado por digest.
FROM python:3.13.7-slim@sha256:5f55cdf0c5d9dc1a415637a5ccc4a9e18663ad203673173b8cda8f8dcacef689

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    AWS_EC2_METADATA_DISABLED=true

# Dependencias con versiones fijadas (las mismas del entorno local);
# solo ruedas binarias, sin compilar codigo durante la construccion.
COPY requirements.txt /tmp/requirements.txt
RUN pip install --only-binary=:all: -r /tmp/requirements.txt \
    && rm /tmp/requirements.txt

WORKDIR /app
COPY common/event_contract.py common/
COPY ingest-consumer/consumer_kinesis_postgres.py ingest-consumer/
COPY scripts/refresh_materialized_view.py scripts/

# Usuario sin privilegios; el codigo queda de solo lectura para el proceso.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin pipeline
USER 10001

CMD ["python", "ingest-consumer/consumer_kinesis_postgres.py", "--check"]

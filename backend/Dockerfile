FROM docker.io/library/python:3.11.18-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1 TZ=UTC HOME=/home/app
WORKDIR /app
COPY backend/requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.lock \
    && pip check \
    && useradd --create-home --uid 10001 app
COPY backend/*.py backend/
COPY database/config.py database/reader.py database/schema.py database/
COPY database/migrations/*.sql database/migrations/
COPY processor/config.py processor/
COPY producer/__init__.py producer/catalog.py producer/
USER app
CMD ["uvicorn", "backend.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log", "--timeout-graceful-shutdown", "8"]

FROM docker.io/library/python:3.11.18-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1 TZ=UTC HOME=/home/app
WORKDIR /app
COPY dashboard/requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.lock \
    && pip check \
    && useradd --create-home --uid 10001 app
COPY backend/models.py backend/models.py
COPY producer/catalog.py producer/catalog.py
COPY contracts/equipment-v1.json contracts/sensor-event-v1.schema.json contracts/
COPY dashboard/*.py dashboard/
COPY dashboard/.streamlit/config.toml .streamlit/config.toml
ENV PYTHONPATH=/app
USER app
CMD ["streamlit", "run", "dashboard/app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--browser.gatherUsageStats=false"]

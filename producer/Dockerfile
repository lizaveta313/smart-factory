FROM docker.io/library/python:3.11.18-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1 TZ=UTC HOME=/home/app
WORKDIR /app
COPY producer/requirements.lock /tmp/requirements.lock
RUN pip install --no-cache-dir --require-hashes --only-binary=:all: -r /tmp/requirements.lock \
    && pip check \
    && useradd --create-home --uid 10001 app
COPY producer/*.py /app/producer/
COPY contracts/ /app/contracts/
USER app
ENTRYPOINT ["python3", "-m", "producer"]
CMD ["--probe"]

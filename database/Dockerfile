FROM docker.io/library/python:3.11.18-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1
ENV TZ=UTC PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /opt/factory
COPY database/requirements.lock /tmp/database.lock
RUN --mount=type=cache,target=/root/.cache/pip,sharing=locked python -m pip install --require-hashes --only-binary=:all: -r /tmp/database.lock
COPY database/*.py database/
COPY database/migrations/*.sql database/migrations/
COPY producer/__init__.py producer/catalog.py producer/
COPY contracts/ contracts/
COPY processor/config.py processor/
USER 10001
ENTRYPOINT ["python", "-m", "database"]
CMD ["init"]

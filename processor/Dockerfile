FROM docker.io/library/flink:1.20.6-scala_2.12-java11@sha256:ebdeccb7a5d9984d40f6d718787988141e4986527d90b4619c53750de2241977 AS flink
FROM docker.io/library/python:3.11.18-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1 AS python-slim
FROM python-slim AS python-amd64
FROM docker.io/library/python:3.11.18-bookworm@sha256:44a0a52367a650db49c0a09d2ecf3abf3940061538a3ec6ae456ba251bd3b149 AS python-arm64

FROM python-${TARGETARCH} AS dependencies
ENV PIP_DISABLE_PIP_VERSION_CHECK=1
COPY processor/build-requirements.lock processor/requirements.lock /tmp/
# The arm64 builder uses the generated C sources from the PyFlink sdist.
RUN --mount=type=cache,target=/root/.cache/pip,sharing=locked python3 -m venv /opt/flink-python \
    && /opt/flink-python/bin/pip install --require-hashes --only-binary=:all: -r /tmp/build-requirements.lock \
    && /opt/flink-python/bin/pip install --require-hashes --no-build-isolation -r /tmp/requirements.lock \
    && /opt/flink-python/bin/pip check

FROM python-slim
ENV JAVA_HOME=/opt/java/openjdk FLINK_HOME=/opt/flink TZ=UTC \
    PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    FLINK_PARALLELISM=2 FLINK_TASK_SLOTS=2 FLINK_JM_MEMORY=1024m FLINK_TM_MEMORY=1728m
ENV PATH="/opt/flink-python/bin:/opt/java/openjdk/bin:/opt/flink/bin:$PATH"

COPY --from=flink --chown=10001:10001 /opt/flink /opt/flink
COPY --from=flink /opt/java/openjdk /opt/java/openjdk
COPY --from=dependencies /opt/flink-python /opt/flink-python
COPY database/requirements.lock /tmp/database.lock
RUN --mount=type=cache,target=/root/.cache/pip,sharing=locked pip install --require-hashes --only-binary=:all: -r /tmp/database.lock
RUN java -version \
    && python -c "import pyflink, pyflink.fn_execution.coder_impl_fast" \
    && useradd --create-home --uid 10001 flink \
    && install -d -o flink -g flink /var/lib/flink /var/lib/flink/checkpoints /var/lib/flink/savepoints

ADD --chmod=0644 --checksum=sha256:b860724fd97d7da0901bfc3859680442f4c1aa2b35ab944407558b393a1cf93e https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.4.0-1.20/flink-sql-connector-kafka-3.4.0-1.20.jar /opt/flink/lib/flink-sql-connector-kafka-3.4.0-1.20.jar
ADD --chmod=0644 --checksum=sha256:de6e78774a55cd97aefd771db5ce4c30404b064897860960a5ad6e172b516699 https://repo.maven.apache.org/maven2/org/apache/flink/flink-connector-jdbc/3.4.0-1.20/flink-connector-jdbc-3.4.0-1.20.jar /opt/flink/lib/flink-connector-jdbc-3.4.0-1.20.jar
ADD --chmod=0644 --checksum=sha256:9776fca62dfc84f312d5c1aff9791f6f3cf56d518a8eca4a3a8dca7a95ef8881 https://repo.maven.apache.org/maven2/org/postgresql/postgresql/42.7.15/postgresql-42.7.15.jar /opt/flink/lib/postgresql-42.7.15.jar
COPY config/flink.yaml /opt/flink/conf/factory.yaml
COPY --chmod=0755 processor/entrypoint.sh /opt/flink/entrypoint.sh
COPY processor/flink_health.py processor/smoke_job.py processor/kafka_smoke_job.py /opt/flink/probes/
COPY processor/*.py /opt/factory/processor/
COPY database/*.py /opt/factory/database/
COPY database/migrations/*.sql /opt/factory/database/migrations/
COPY producer/__init__.py producer/catalog.py /opt/factory/producer/
COPY contracts/ /opt/factory/contracts/
ENV PYTHONPATH=/opt/factory
WORKDIR /opt/flink
USER flink
ENTRYPOINT ["/opt/flink/entrypoint.sh"]
CMD ["jobmanager"]

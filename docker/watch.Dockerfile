# streamcast-watch: the publisher (`publish`) and the alerter (`alert`) from one
# image, with the `aws` extra, so the alerter's SNS notifier and CloudWatch
# liveness are there and the publisher simply never builds them. Neither the
# broker nor its storage dependencies are installed: the watch talks to a
# broker over a socket, through streamcast-client alone.
FROM python:3.12-slim-bookworm AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.9 /uv /usr/local/bin/uv
WORKDIR /opt/streamcast
# The workspace's root metadata and lock resolve the members; only the watch,
# the client it pins exactly, and their dependencies are installed.
COPY pyproject.toml uv.lock README.md LICENSE NOTICE ./
COPY client ./client
COPY watch ./watch
# The read-only runtime cannot cache bytecode, so compile it here.
RUN uv sync --frozen --no-dev --no-editable --compile-bytecode \
        --package streamcast-watch --extra aws

FROM python:3.12-slim-bookworm AS runtime
LABEL org.opencontainers.image.source="https://github.com/nhobin219/streamcast" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.description="streamcast-watch: publish Kubernetes state as OTel metric rows, and alert on rules over streamcast streams"
# ca-certificates for the AWS endpoints; the Kubernetes API is verified
# against the CA the pod has mounted instead.
RUN apt-get update \
    && apt-get install -y --no-install-recommends tini ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 10001 watch \
    && useradd --uid 10001 --gid 10001 --no-create-home watch
COPY --from=build /opt/streamcast/.venv /opt/streamcast/.venv
# Nothing is written at run time: no bytecode, no cache, no state. HOME is
# only somewhere for a library to look; a read-only root filesystem needs no
# writable mount.
ENV PATH="/opt/streamcast/.venv/bin:$PATH" \
    HOME="/tmp" \
    PYTHONDONTWRITEBYTECODE="1" \
    PYTHONUNBUFFERED="1"
USER 10001:10001
# /healthz, for both commands' probes.
EXPOSE 8080
ENTRYPOINT ["tini", "--", "streamcast-watch"]
CMD ["--help"]

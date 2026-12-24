# syntax=docker/dockerfile:1

FROM python:3.14-slim@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0 AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

# Install into a self-contained venv without pip so the runtime stage can copy
# a single isolated directory with no pip/build tooling left behind.
RUN python -m venv --without-pip /opt/venv \
    && python -m pip --python /opt/venv/bin/python install --no-cache-dir pandas uniplot

FROM python:3.14-slim@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0 AS runtime

LABEL org.opencontainers.image.source="https://github.com/fiaisis/jobcontroller"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    PATH="/opt/venv/bin:${PATH}"

# The secret sauce here is to have this entrypoint at the end of a runner's dockerfile
RUN groupadd --gid 10001 app \
    && useradd --uid 10001 --gid app --no-create-home --home-dir /tmp --shell /sbin/nologin app \
    && printf '#!/bin/sh\nexec python -c "$@"\n' > /entrypoint.sh \
    && chmod 0555 /entrypoint.sh

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv

USER 10001:10001

ENTRYPOINT ["/entrypoint.sh"]

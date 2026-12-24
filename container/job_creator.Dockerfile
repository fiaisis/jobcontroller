# syntax=docker/dockerfile:1

FROM python:3.14-slim@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0 AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /build

COPY ./job_creator/pyproject.toml ./job_creator/README.md ./
COPY ./job_creator/jobcreator ./jobcreator

# Install into a self-contained venv without pip so the runtime stage can copy
# a single isolated directory with no pip/build tooling left behind.
RUN python -m venv --without-pip /opt/venv \
    && python -m pip --python /opt/venv/bin/python install --no-cache-dir .

FROM python:3.14-slim@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0 AS runtime

LABEL org.opencontainers.image.source="https://github.com/fiaisis/jobcontroller"

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    PATH="/opt/venv/bin:${PATH}"

WORKDIR /app

COPY --from=builder /opt/venv /opt/venv

# NOTE: jobcreator currently runs as root because it creates output directories
# (mkdir) on CephFS (/ceph), where existing directories are 0755 root:root.
CMD ["jobcreator"]


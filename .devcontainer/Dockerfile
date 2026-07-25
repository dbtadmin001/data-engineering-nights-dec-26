# Base image pinned by digest for reproducibility
# To update: run scripts/update_base_image.sh
FROM python:3.11-slim@sha256:db3ff2e1800a8581e2c48a27c3995339d47bdf046da21c7627accd3d51053a93 AS base

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN apt-get update \
    && apt-get install -y --no-install-recommends bash curl git make ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

COPY requirements-dev.txt /tmp/requirements-dev.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dev.txt

# ---- dev stage --------------------------------------------------------
# Adds a JVM (required by PySpark), PySpark + Delta Lake (version-matched),
# and JupyterLab so a Jupyter kernel can run real local Spark against
# fixture data. Not part of the `base` stage the `ci` compose service
# builds from, so CI stays fast and lint/compile/placeholder-test-only.
FROM base AS dev

RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jdk-headless procps \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

COPY requirements-dev-jupyter.txt /tmp/requirements-dev-jupyter.txt
RUN pip install --no-cache-dir -r /tmp/requirements-dev-jupyter.txt

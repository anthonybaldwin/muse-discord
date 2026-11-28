# syntax=docker/dockerfile:1
FROM debian:bookworm-slim AS base

ARG DEBIAN_FRONTEND=noninteractive

# Runtime + optional one-time BlueZ D-Bus pairing + headless Opus/WAV audio transcoding
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates \
        git \
        python3 \
        python3-venv \
        python3-pip \
        python3-dbus \
        python3-gi \
        gir1.2-glib-2.0 \
        ffmpeg \
    && rm -rf /var/lib/apt/lists/*

# Non-root UID/GID 1000 matching standard Linux / Raspberry Pi default user
RUN groupadd -g 1000 muse \
    && useradd -u 1000 -g 1000 -d /data -s /usr/sbin/nologin muse \
    && mkdir -p /data /app \
    && chown -R 1000:1000 /data /app

# Inherit Debian's system python3-dbus & python3-gi for one-time `muse-discord pair`
RUN python3 -m venv --system-site-packages /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir --upgrade pip "setuptools>=77" wheel

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src/ ./src/

RUN /opt/venv/bin/pip install --no-cache-dir .

# Optional test target (`docker build --target test .`) — skipped during normal prod builds
FROM base AS test
COPY tests/ ./tests/
RUN /opt/venv/bin/pip install --no-cache-dir "pytest>=8.0" "pytest-asyncio>=0.23" \
    && chown -R 1000:1000 /app
USER 1000:1000
RUN /opt/venv/bin/pytest -v

# Final lean production image (default build target)
FROM base AS prod
RUN apt-get purge -y git python3-pip \
    && apt-get autoremove -y \
    && rm -rf /root/.cache /var/lib/apt/lists/*

ENV PATH="/opt/venv/bin:${PATH}" \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MUSE_DISCORD_STATE_DIR="/data" \
    MUSEGADGET_STATE_DIR="/data/musegadget"

VOLUME ["/data"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=25s --retries=3 \
    CMD ["/opt/venv/bin/muse-discord", "healthcheck"]

USER 1000:1000
ENTRYPOINT ["/opt/venv/bin/muse-discord"]
CMD ["run"]

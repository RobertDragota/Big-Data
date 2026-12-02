FROM python:3.11-slim-bookworm

ARG INSTALL_SPARK=0

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

RUN if [ "$INSTALL_SPARK" = "1" ]; then \
      apt-get update \
      && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
      && rm -rf /var/lib/apt/lists/*; \
    fi

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN if [ "$INSTALL_SPARK" = "1" ]; then pip install ".[spark]"; else pip install .; fi

CMD ["wikipulse", "--help"]

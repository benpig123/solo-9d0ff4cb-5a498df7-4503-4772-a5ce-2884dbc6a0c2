FROM python:3.11-slim

# Runtime defaults; Compose overrides STORE_DIR and publishes the port.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    STORE_DIR=/data/store \
    CHUNK_SIZE=1048576

WORKDIR /app

# Install dependencies first for better layer caching.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Application code and the stdlib-only demo scripts (used by the Compose
# `demo` profile service).
COPY app ./app
COPY scripts ./scripts

# Persistent object library volume.
RUN mkdir -p /data/store
VOLUME ["/data/store"]

EXPOSE 8000

# Health check uses the stdlib only (slim images do not ship curl).
HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=5 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=3)" || exit 1

# Single worker: the in-process threadpool handles concurrent transfers, and
# per-name flock + revision CAS keep metadata safe even if workers are scaled.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--workers", "1"]

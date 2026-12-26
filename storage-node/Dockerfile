FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    CHUNK_DIR=/data/chunks \
    PORT=9001

WORKDIR /app

COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

RUN useradd --create-home --shell /usr/sbin/nologin appuser \
    && mkdir -p /data/chunks \
    && chown -R appuser:appuser /data /app

COPY --chown=appuser:appuser app/main.py ./app/main.py

USER appuser

EXPOSE 9001 9002 9003

HEALTHCHECK --interval=15s --timeout=5s --start-period=10s --retries=3 \
    CMD ["python", "-c", "import os, sys, urllib.request; port = os.getenv('PORT', '9001'); r = urllib.request.urlopen(f'http://127.0.0.1:{port}/health/ready', timeout=3); sys.exit(0 if r.status == 200 else 1)"]

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "9001"]

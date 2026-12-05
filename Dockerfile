FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /srv/app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts

ENV DATA_DIR=/data \
    SPILL_DIR=/spill \
    TOTAL_SPILL_LIMIT=512MB \
    DUCKDB_MEMORY_LIMIT=128MB \
    DUCKDB_THREADS=2 \
    MAX_RESULT_ROWS=10000 \
    JOB_TTL_SECONDS=3600

EXPOSE 8000

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]

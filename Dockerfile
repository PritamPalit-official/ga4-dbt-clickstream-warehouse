FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    GA4_DUCKDB_PATH=/app/data/ga4_warehouse.duckdb \
    GA4_SNAPSHOT_PATH=/app/assets/readout_snapshot.json

WORKDIR /app

RUN groupadd --system appuser && useradd --system --gid appuser appuser

COPY requirements.txt ./
RUN pip install --upgrade pip && pip install -r requirements.txt

COPY ga4kit ./ga4kit
COPY dbt_project ./dbt_project
COPY sql ./sql
COPY docs ./docs
COPY data/fixtures ./data/fixtures
COPY api.py pyproject.toml .sqlfluff ./

# Materialize deterministic 60k-event DuckDB warehouse & verified snapshot inside image
RUN python -m ga4kit.pipeline --skip-scale-benchmark --skip-demo-gif \
    && chown -R appuser:appuser /app

USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/health', timeout=3)" || exit 1

CMD ["uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8000"]

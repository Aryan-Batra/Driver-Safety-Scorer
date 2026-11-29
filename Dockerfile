FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY driver_safety_scorer.py healthcheck.py ./

# Run as a non-root user.
RUN useradd --create-home --uid 10001 appuser
USER appuser

# Health/readiness/metrics endpoints (HEALTH_SERVER_PORT).
EXPOSE 8080

# Liveness probe via stdlib only — the slim image has no curl.
# healthcheck.py exits 0 only when /healthz returns 200, i.e. the consumer
# poll loop is alive and not stalled. Any connection error exits 1 cleanly.
HEALTHCHECK --interval=30s --timeout=5s --start-period=20s --retries=3 \
    CMD ["python", "healthcheck.py"]

CMD ["python", "-u", "driver_safety_scorer.py"]
            
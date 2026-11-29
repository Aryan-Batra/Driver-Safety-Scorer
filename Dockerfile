FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY driver_safety_scorer.py ./

# Run as a non-root user.
RUN useradd --create-home --uid 10001 appuser
USER appuser

CMD ["python", "-u", "driver_safety_scorer.py"]

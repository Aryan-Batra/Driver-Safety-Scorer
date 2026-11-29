FROM python:3.11-slim

WORKDIR /app

# Install confluent-kafka via Debian apt (bypasses PyPI SSLEOFError inside Condense builder)
RUN apt-get update && apt-get install -y --no-install-recommends \
    python3-confluent-kafka \
    && rm -rf /var/lib/apt/lists/*

ENV PYTHONPATH="/usr/lib/python3/dist-packages:${PYTHONPATH}"

COPY driver_safety_scorer.py healthcheck.py ./

CMD ["python", "-u", "driver_safety_scorer.py"]
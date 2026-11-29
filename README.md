# Driver Safety Scorer

A stateless Kafka streaming service that consumes raw vehicle telemetry events,
applies real-time safety deductions, classifies risk, and republishes scored
events plus alerts.

> **Repo:** https://github.com/Aryan-Batra/Driver-Safety-Scorer

## Flow

```
INPUT_TOPIC  -->  score_event()  -->  SCORED_TOPIC         (every event)
                                 -->  ALERTS_TOPIC         (violations / HIGH risk)
                                 -->  DEAD_LETTER_TOPIC    (malformed / failed)
```

## Safety rules

`safety_score` starts at **100** and deductions stack (floored at 0):

| Condition | Deduction | Tag |
|---|---|---|
| `speed > 80` | -8 | `OVERSPEEDING` |
| `speed > 110` | -15 | `EXTREME_SPEEDING` |
| `deceleration < -4.5` m/s² or speed drop > 18 km/h in one tick | -12 | `HARSH_BRAKING` |
| `acceleration > 4.0` m/s² or speed jump > 18 km/h in one tick | -7 | `RAPID_ACCELERATION` |
| `rpm > 4500` | -4 | `HIGH_RPM` |

`risk_level`: **HIGH** if `safety_score < 50`, **MEDIUM** if `50 <= score < 80`, else **LOW**.

## Output payloads

**Scored event → `SCORED_TOPIC`** (every processed event):
```json
{
  "vehicle_id": "v-123",
  "speed": 92.4,
  "rpm": 5100,
  "safety_score": 73,
  "risk_level": "MEDIUM",
  "violations": ["OVERSPEEDING", "HIGH_RPM"],
  "lat": 12.97,
  "lon": 77.59,
  "processed_at": "2024-05-01T10:00:00Z"
}
```

**Alert → `ALERTS_TOPIC`** (whenever `violations` is non-empty or `risk_level == "HIGH"`):
```json
{
  "vehicle_id": "v-123",
  "risk_level": "MEDIUM",
  "safety_score": 73,
  "violations": ["OVERSPEEDING", "HIGH_RPM"],
  "lat": 12.97,
  "lon": 77.59,
  "alerted_at": "2024-05-01T10:00:00Z"
}
```

## Configuration

All configuration is via environment variables (see `env_variables.json` /
`.env.example`). Required variables are validated at startup — the service
fails fast if any are missing.

## Delivery semantics

- **At-least-once**: offsets are committed only after the scored event (and any
  alert) is successfully published.
- Producer publishes use exponential-backoff retries; exhausted or malformed
  messages are routed to `DEAD_LETTER_TOPIC`.

## Run locally

```bash
pip install -r requirements.txt
export KAFKA_BROKER_URL=localhost:9092
export INPUT_TOPIC=vehicle-telemetry
export SCORED_TOPIC=vehicle-telemetry-scored
export ALERTS_TOPIC=vehicle-telemetry-alerts
export DEAD_LETTER_TOPIC=vehicle-telemetry-dlq
export CONSUMER_GROUP_ID=vehicle-safety-scoring
python -u driver_safety_scorer.py
```

## Run with Docker

```bash
docker build -t driver-safety-scorer .
docker run --rm --env-file .env driver-safety-scorer
```

## Tests

```bash
pip install pytest
pytest test_driver_safety_scorer.py -v
```

## Graceful shutdown

The service handles `SIGTERM`/`SIGINT`: it stops polling, flushes the producer,
and closes the consumer before exiting — suitable for Kubernetes rolling
updates.

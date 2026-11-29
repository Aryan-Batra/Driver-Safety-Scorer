# Walkthrough — Vehicle Telemetry Safety Scoring Consumer

## What was built

A stateless Kafka streaming service (Python) that consumes raw vehicle
telemetry, applies real-time safety deductions, classifies risk, and
republishes scored events plus alerts. It runs as a single container process
suitable for Kubernetes (graceful shutdown, env-only config, no local state).

## Files

| File | Purpose |
|---|---|
| `app.py` | Main service: config, scoring logic, Kafka consumer/producer loop. |
| `test_app.py` | pytest suite (Kafka I/O mocked). |
| `requirements.txt` | Pins `confluent-kafka`. |
| `Dockerfile` | `python:3.11-slim`, non-root user, `python -u app.py`. |
| `env_variables.json` | Platform env-var schema. |
| `.env.example` | Local `.env` template. |
| `README.md` | Usage, rules, payloads, run commands. |
| `.gitignore` | Python standard ignores. |

## Processing flow

```
INPUT_TOPIC ──► score_event() ──► SCORED_TOPIC      (every event)
                             ├──► ALERTS_TOPIC      (violations or HIGH risk)
                             └──► DEAD_LETTER_TOPIC (malformed / publish failures)
```

## Scoring logic (`app.py`)

- `safety_score` starts at **100**; deductions stack and are floored at 0.
- Violation tags & deductions:

  | Condition | Deduction | Tag |
  |---|---|---|
  | `speed > 80` | -8 | `OVERSPEEDING` |
  | `speed > 110` | -15 | `EXTREME_SPEEDING` |
  | `deceleration < -4.5` m/s² **or** speed drop > 18 km/h in one tick | -12 | `HARSH_BRAKING` |
  | `acceleration > 4.0` m/s² **or** speed jump > 18 km/h in one tick | -7 | `RAPID_ACCELERATION` |
  | `rpm > 4500` | -4 | `HIGH_RPM` |

- `risk_level`: `HIGH` if score < 50, `MEDIUM` if 50 ≤ score < 80, else `LOW`.
- Tick-to-tick deltas are derived from per-vehicle last speed (kept in an
  in-memory `VehicleState` map). Explicit `acceleration` / `deceleration`
  fields are honored when present.

### Key functions
- `score_event(event, state)` — pure scoring, returns the scored payload.
- `classify_risk(score)` — risk mapping.
- `build_alert(scored)` — alert payload.
- `SafetyScoringService._handle_message(msg)` — decode → score → publish →
  commit; malformed or failed messages go to the DLT.
- `publish_with_retry(...)` — exponential-backoff publish wrapper.

## Delivery semantics

**At-least-once.** Offsets are committed (`enable.auto.commit=False`,
`commit(message=msg)`) only after the scored event (and alert, if any) is
successfully published. Publishing uses exponential-backoff retries;
exhausted or malformed messages are routed to `DEAD_LETTER_TOPIC`.

## Operational behavior

- **Startup**: `Config.from_env()` validates all required env vars and exits
  with a clear error if any are missing.
- **Shutdown**: `SIGTERM`/`SIGINT` set a shutdown flag; the loop stops polling,
  the producer is flushed, and the consumer is closed.
- **Concurrency**: single-threaded poll loop; producer delivery callbacks are
  synchronized with a `threading.Event`.

## Configuration

All config is env-driven. Required: `KAFKA_BROKER_URL`, `INPUT_TOPIC`,
`SCORED_TOPIC`, `ALERTS_TOPIC`, `DEAD_LETTER_TOPIC`, `CONSUMER_GROUP_ID`.
Optional (with defaults): `KAFKA_SECURITY_PROTOCOL` (SASL_PLAINTEXT),
`KAFKA_SASL_MECHANISM` (SCRAM-SHA-512), `KAFKA_SASL_USERNAME`,
`KAFKA_SASL_PASSWORD`, `AUTO_OFFSET_RESET`, `PRODUCER_RETRIES`,
`PRODUCER_RETRY_BACKOFF_MS`, `SESSION_TIMEOUT_MS`, `LOG_LEVEL`.
See `env_variables.json` / `.env.example`.

## Running

```bash
# Local
pip install -r requirements.txt
cp .env.example .env      # fill in broker + credentials
python -u app.py

# Docker
docker build -t vehicle-safety-scoring .
docker run --rm --env-file .env vehicle-safety-scoring

# Tests
pip install pytest
pytest test_app.py -v
```

## Tests

`test_app.py` covers:
- Risk-level boundaries (`classify_risk`).
- Clean event → score 100 / LOW.
- Each violation tag (explicit fields and tick-delta derivation).
- Multiple stacked violations, score floor at 0, missing/non-numeric fields.
- `build_alert` field mapping.
- `Config.from_env` (missing-required fail-fast + success).
- Service message handling: valid publish + commit, alert on violation,
  malformed JSON → DLT, publish failure → DLT, null payload → commit only.
- `publish_with_retry` success and retry exhaustion.

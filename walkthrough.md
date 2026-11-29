# Walkthrough — Vehicle Telemetry Safety Scoring Consumer

## What was built

A stateless Kafka streaming service (Python) that consumes raw vehicle
telemetry, applies real-time safety deductions, classifies risk, and
republishes scored events plus alerts. It runs as a single container process
suitable for Kubernetes (graceful shutdown, env-only config, no local state).

## Files

| File | Purpose |
|---|---|
| `driver_safety_scorer.py` | Main service: config, scoring logic, Kafka consumer/producer loop. |
| `test_driver_safety_scorer.py` | pytest suite (Kafka I/O mocked). |
| `requirements.txt` | Pins `confluent-kafka`. |
| `Dockerfile` | `python:3.11-slim`, non-root user, `python -u driver_safety_scorer.py`. |
| `env_variables.json` | Platform env-var schema. |
| `.env.example` | Local `.env` template. |
| `README.md` | Usage, rules, payloads, run commands. |
| `.gitignore` | Python standard ignores. |
| `.dockerignore` | Excludes git/caches/venv/docs from the image build context. |

## Git repository & container image

The project is now a local git repo on branch `main` with two commits
(`Initial commit` + `Add .dockerignore`).

### Build the container image

No container runtime is installed on this machine, so run this wherever
Docker is available:

```bash
docker build -t vehicle-telemetry-safety-scorer:latest .
```

Run it (Kafka must be reachable from the container):

```bash
docker run --rm \
  -e KAFKA_BROKER_URL=host.docker.internal:9092 \
  -e INPUT_TOPIC=vehicle-telemetry \
  -e SCORED_TOPIC=vehicle-telemetry-scored \
  -e ALERTS_TOPIC=vehicle-telemetry-alerts \
  -e DEAD_LETTER_TOPIC=vehicle-telemetry-dlq \
  vehicle-telemetry-safety-scorer:latest
```

### Create the public GitHub repo and push

Authentication must be done by you — no credentials are handled by the agent.

**Option A — GitHub CLI** (`gh auth login` first):

```bash
cd /home/condense/workspace
gh repo create vehicle-telemetry-safety-scorer --public --source=. --remote=origin --push
```

**Option B — plain git** (create the empty public repo in the GitHub UI first):

```bash
cd /home/condense/workspace
git remote add origin https://github.com/<your-user>/vehicle-telemetry-safety-scorer.git
git push -u origin main
```

### Automated image build & publish (GHCR)

`.github/workflows/docker-publish.yml` builds the image on every pull request
and publishes it to the GitHub Container Registry on `main` and on `v*.*.*`
tags — no local Docker required.

| Trigger | Behaviour |
|---|---|
| Pull request → `main` | Build only (no push). Proves the Dockerfile still builds. |
| Push → `main` | Build + push `latest`, `main`, and `sha-<short>` tags. |
| Push tag `v*.*.*` | Build + push `1.2.3`, `1.2`, and `latest` tags. |
| Manual dispatch | Same as a `main` push. |

Images are published to `ghcr.io/<owner>/driver-safety-scorer`.

Authentication uses the automatically provided `GITHUB_TOKEN` (the workflow
declares `packages: write`), so no repository secrets need to be configured.
The build also emits provenance attestation and an SBOM.

Pull the published image:

```bash
docker pull ghcr.io/<owner>/driver-safety-scorer:latest
```

By default the package is private. To make it public: GitHub → your profile →
**Packages** → `driver-safety-scorer` → **Package settings** → *Change
visibility*.

## Processing flow

```
INPUT_TOPIC ──► score_event() ──► SCORED_TOPIC      (every event)
                             ├──► ALERTS_TOPIC      (violations or HIGH risk)
                             └──► DEAD_LETTER_TOPIC (malformed / publish failures)
```

## Scoring logic (`driver_safety_scorer.py`)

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
python -u driver_safety_scorer.py

# Docker
docker build -t vehicle-safety-scoring .
docker run --rm --env-file .env vehicle-safety-scoring

# Tests
pip install pytest
pytest test_driver_safety_scorer.py -v
```

## Tests

`test_driver_safety_scorer.py` covers:
- Risk-level boundaries (`classify_risk`).
- Clean event → score 100 / LOW.
- Each violation tag (explicit fields and tick-delta derivation).
- Multiple stacked violations, score floor at 0, missing/non-numeric fields.
- `build_alert` field mapping.
- `Config.from_env` (missing-required fail-fast + success).
- Service message handling: valid publish + commit, alert on violation,
  malformed JSON → DLT, publish failure → DLT, null payload → commit only.
- `publish_with_retry` success and retry exhaustion.

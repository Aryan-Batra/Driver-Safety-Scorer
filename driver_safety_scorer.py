"""
Driver Safety Scorer
====================

A stateless streaming service that consumes raw vehicle telemetry events from
Kafka, applies real-time safety deductions, classifies risk, and republishes
scored events plus alerts.

Flow:
    INPUT_TOPIC  -->  score_event()  -->  SCORED_TOPIC   (every event)
                                     -->  ALERTS_TOPIC   (violations / HIGH risk)
                                     -->  DEAD_LETTER_TOPIC (malformed / failed)

Design notes:
- Configuration is sourced entirely from environment variables (validated at
  startup; fail-fast on missing required values).
- Graceful shutdown on SIGTERM/SIGINT: stop polling, flush producer, close
  consumer.
- Manual offset commits happen only after the scored event is successfully
  published (at-least-once delivery).
- Producer retries use exponential backoff; exhausted messages go to the DLT.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import sys
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

# ---------------------------------------------------------------------------
# Structured logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format='{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)
log = logging.getLogger("safety-scoring")

# ---------------------------------------------------------------------------
# Configuration (env-driven, validated at startup)
# ---------------------------------------------------------------------------
REQUIRED_ENV = [
    "KAFKA_BROKER_URL",
    "INPUT_TOPIC",
    "SCORED_TOPIC",
    "ALERTS_TOPIC",
    "DEAD_LETTER_TOPIC",
    "CONSUMER_GROUP_ID",
]


@dataclass
class Config:
    """Runtime configuration resolved from environment variables."""

    broker_url: str
    input_topic: str
    scored_topic: str
    alerts_topic: str
    dead_letter_topic: str
    consumer_group_id: str
    security_protocol: str = "SASL_PLAINTEXT"
    sasl_mechanism: str = "SCRAM-SHA-512"
    sasl_username: str = ""
    sasl_password: str = ""
    auto_offset_reset: str = "earliest"
    producer_retries: int = 5
    producer_retry_backoff_ms: int = 500
    session_timeout_ms: int = 45000
    max_tracked_vehicles: int = 10000
    state_ttl_seconds: int = 900
    max_delta_window_ms: int = 5000
    health_server_port: int = 8080
    health_stall_threshold_seconds: int = 60
    max_poll_interval_ms: int = 300000
    heartbeat_interval_ms: int = 3000

    @classmethod
    def from_env(cls) -> "Config":
        missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
        if missing:
            raise SystemExit(
                f"FATAL: missing required environment variables: {', '.join(missing)}"
            )
        return cls(
            broker_url=os.environ["KAFKA_BROKER_URL"],
            input_topic=os.environ["INPUT_TOPIC"],
            scored_topic=os.environ["SCORED_TOPIC"],
            alerts_topic=os.environ["ALERTS_TOPIC"],
            dead_letter_topic=os.environ["DEAD_LETTER_TOPIC"],
            consumer_group_id=os.environ["CONSUMER_GROUP_ID"],
            security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            sasl_username=os.getenv("KAFKA_SASL_USERNAME", ""),
            sasl_password=os.getenv("KAFKA_SASL_PASSWORD", ""),
            auto_offset_reset=os.getenv("AUTO_OFFSET_RESET", "earliest"),
            producer_retries=int(os.getenv("PRODUCER_RETRIES", "5")),
            producer_retry_backoff_ms=int(os.getenv("PRODUCER_RETRY_BACKOFF_MS", "500")),
            session_timeout_ms=int(os.getenv("SESSION_TIMEOUT_MS", "45000")),
            max_tracked_vehicles=int(os.getenv("MAX_TRACKED_VEHICLES", "10000")),
            state_ttl_seconds=int(os.getenv("STATE_TTL_SECONDS", "900")),
            max_delta_window_ms=int(os.getenv("MAX_DELTA_WINDOW_MS", "5000")),
            health_server_port=int(os.getenv("HEALTH_SERVER_PORT", "8080")),
            health_stall_threshold_seconds=int(os.getenv("HEALTH_STALL_THRESHOLD_SECONDS", "60")),
            max_poll_interval_ms=int(os.getenv("MAX_POLL_INTERVAL_MS", "300000")),
            heartbeat_interval_ms=int(os.getenv("HEARTBEAT_INTERVAL_MS", "3000")),
        )

    def warn_on_retry_budget(self) -> Optional[str]:
        """Warn if the retry budget can exceed the consumer poll interval.

        A retry chain that outlives ``max.poll.interval.ms`` causes the broker
        to evict the consumer mid-processing, which shows up as a rebalance
        loop rather than an obvious error. Returns the warning text (or None)
        so it can be logged and unit-tested.
        """
        attempts = self.producer_retries + 1
        # Worst case: exponential backoff sum + one 10s delivery wait per attempt.
        backoff_total_s = sum(
            (self.producer_retry_backoff_ms / 1000.0) * (2 ** i)
            for i in range(self.producer_retries)
        )
        worst_case_s = backoff_total_s + (attempts * 10.0)
        budget_ms = int(worst_case_s * 1000)

        if budget_ms >= self.max_poll_interval_ms:
            return (
                f"Retry budget ({budget_ms}ms) can exceed max.poll.interval.ms "
                f"({self.max_poll_interval_ms}ms) — the consumer may be evicted "
                f"mid-processing and enter a rebalance loop. Raise "
                f"MAX_POLL_INTERVAL_MS or lower PRODUCER_RETRIES."
            )
        return None


# ---------------------------------------------------------------------------
# Safety scoring rules
# ---------------------------------------------------------------------------
OVERSPEEDING_THRESHOLD = 80.0
EXTREME_SPEEDING_THRESHOLD = 110.0
HARSH_DECELERATION_THRESHOLD = -4.5      # m/s^2
HARSH_BRAKING_SPEED_DROP = 18.0          # km/h in one tick
RAPID_ACCELERATION_THRESHOLD = 4.0       # m/s^2
RAPID_ACCELERATION_SPEED_JUMP = 18.0     # km/h in one tick
HIGH_RPM_THRESHOLD = 4500

DEDUCTIONS = {
    "OVERSPEEDING": 8,
    "EXTREME_SPEEDING": 15,
    "HARSH_BRAKING": 12,
    "RAPID_ACCELERATION": 7,
    "HIGH_RPM": 4,
}

INITIAL_SCORE = 100

# How long to spend draining a full producer queue before giving up, in seconds.
BUFFER_DRAIN_TIMEOUT_S = 5.0


@dataclass
class VehicleState:
    """Last-known per-vehicle values used to derive tick-to-tick deltas."""

    last_speed: Optional[float] = None
    last_timestamp: Optional[float] = None


def _to_float(value: Any) -> Optional[float]:
    """Best-effort numeric coercion; returns None for missing/invalid values."""
    if value is None:
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _num_or_zero(value: Any) -> float:
    """Coerce to float, treating missing/invalid as 0.0.

    Uses an explicit ``is None`` check rather than ``or`` so that a legitimate
    ``0`` is preserved and never confused with a missing field.
    """
    parsed = _to_float(value)
    return 0.0 if parsed is None else parsed


def classify_risk(safety_score: int) -> str:
    """Map a safety score to a risk level."""
    if safety_score < 50:
        return "HIGH"
    if safety_score < 80:
        return "MEDIUM"
    return "LOW"


def score_event(
    event: Dict[str, Any],
    state: VehicleState,
    max_delta_window_ms: int = 5000,
    now: Optional[float] = None,
) -> Dict[str, Any]:
    """
    Apply safety deductions to a single telemetry event.

    Returns the scored payload ready to be published to SCORED_TOPIC. Does not
    mutate ``state`` — the caller updates state after a successful publish so
    that redelivered messages are scored consistently.

    Tick-to-tick deltas (harsh braking / rapid acceleration) are only derived
    when the previous sample is recent enough (``max_delta_window_ms``). A large
    gap — a vehicle that went silent, or an out-of-order redelivery — would
    otherwise make a normal speed change look like a single-tick spike.
    """
    speed = _num_or_zero(event.get("speed"))
    rpm = _num_or_zero(event.get("rpm"))
    violations: List[str] = []

    # --- Overspeeding / extreme speeding -----------------------------------
    if speed > EXTREME_SPEEDING_THRESHOLD:
        violations.append("EXTREME_SPEEDING")
    elif speed > OVERSPEEDING_THRESHOLD:
        violations.append("OVERSPEEDING")

    # --- Delta window gate -------------------------------------------------
    # Only trust last_speed if the previous sample is recent enough.
    now = time.time() if now is None else now
    previous_is_recent = (
        state.last_speed is not None
        and state.last_timestamp is not None
        and (now - state.last_timestamp) <= (max_delta_window_ms / 1000.0)
    )

    # --- Harsh braking -----------------------------------------------------
    explicit_decel = _to_float(event.get("deceleration"))
    speed_drop = None
    if previous_is_recent:
        speed_drop = state.last_speed - speed

    harsh_braking = (
        (explicit_decel is not None and explicit_decel < HARSH_DECELERATION_THRESHOLD)
        or (speed_drop is not None and speed_drop > HARSH_BRAKING_SPEED_DROP)
    )
    if harsh_braking:
        violations.append("HARSH_BRAKING")

    # --- Rapid acceleration ------------------------------------------------
    explicit_accel = _to_float(event.get("acceleration"))
    speed_jump = None
    if previous_is_recent:
        speed_jump = speed - state.last_speed

    rapid_accel = (
        (explicit_accel is not None and explicit_accel > RAPID_ACCELERATION_THRESHOLD)
        or (speed_jump is not None and speed_jump > RAPID_ACCELERATION_SPEED_JUMP)
    )
    if rapid_accel:
        violations.append("RAPID_ACCELERATION")

    # --- High RPM / engine stress -----------------------------------------
    if rpm > HIGH_RPM_THRESHOLD:
        violations.append("HIGH_RPM")

    # --- Score -------------------------------------------------------------
    score = INITIAL_SCORE
    for tag in violations:
        score -= DEDUCTIONS.get(tag, 0)
    score = max(0, min(INITIAL_SCORE, score))

    return {
        "vehicle_id": event.get("vehicle_id"),
        "speed": speed,
        "rpm": rpm,
        "safety_score": score,
        "risk_level": classify_risk(score),
        "violations": violations,
        "lat": _to_float(event.get("lat")),
        "lon": _to_float(event.get("lon")),
        "processed_at": _utc_now_iso(),
    }


def _utc_now_iso() -> str:
    """Current UTC time as an ISO-8601 string with a ``Z`` suffix."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def build_alert(scored: Dict[str, Any]) -> Dict[str, Any]:
    """Construct an alert payload from a scored event.

    ``alerted_at`` is stamped here, at alert-emission time, and is deliberately
    distinct from the scored event's ``processed_at`` (when scoring ran).
    """
    return {
        "vehicle_id": scored["vehicle_id"],
        "risk_level": scored["risk_level"],
        "safety_score": scored["safety_score"],
        "violations": scored["violations"],
        "lat": scored["lat"],
        "lon": scored["lon"],
        "alerted_at": _utc_now_iso(),
    }


# ---------------------------------------------------------------------------
# Kafka helpers
# ---------------------------------------------------------------------------
def _common_kafka_conf(cfg: Config) -> Dict[str, Any]:
    conf: Dict[str, Any] = {
        "bootstrap.servers": cfg.broker_url,
        "security.protocol": cfg.security_protocol,
        "sasl.mechanism": cfg.sasl_mechanism,
    }
    if cfg.sasl_username:
        conf["sasl.username"] = cfg.sasl_username
    if cfg.sasl_password:
        conf["sasl.password"] = cfg.sasl_password
    if "SSL" in cfg.security_protocol.upper():
        conf["enable.ssl.certificate.verification"] = False
    return conf


def _delivery_report(err, msg) -> None:
    if err is not None:
        log.error("Delivery failed for topic %s: %s", msg.topic(), err)


def publish_with_retry(
    producer: Producer,
    topic: str,
    key: Optional[str],
    payload: Dict[str, Any],
    retries: int,
    backoff_ms: int,
) -> bool:
    """
    Publish a JSON payload with exponential-backoff retries.

    Returns True on success. Raises the last exception if all retries fail so
    the caller can route the message to the dead-letter topic.
    """
    data = json.dumps(payload).encode("utf-8")
    last_err: Optional[Exception] = None
    key_bytes = key.encode("utf-8") if key else None

    for attempt in range(retries + 1):
        delivered = threading.Event()
        result: Dict[str, Any] = {"err": None}

        def _cb(err, _msg, _res=result, _evt=delivered):
            _res["err"] = err
            _evt.set()

        try:
            producer.produce(
                topic,
                key=key_bytes,
                value=data,
                callback=_cb,
            )
            producer.poll(0)
            if delivered.wait(timeout=10):
                if result["err"] is None:
                    return True
                last_err = result["err"]
            else:
                last_err = TimeoutError("producer delivery callback timed out")
        except BufferError as exc:
            # Local queue full. Do NOT re-produce immediately — the payload was
            # not enqueued, but blindly retrying into a still-full queue would
            # spin. Drain the queue with a bounded poll() loop instead, so the
            # in-flight batch can complete and free space.
            last_err = exc
            drained = 0.0
            while drained < BUFFER_DRAIN_TIMEOUT_S:
                producer.poll(0.1)
                drained += 0.1
                try:
                    # Probe whether the queue has room by attempting to enqueue
                    # the real payload only once space frees up.
                    producer.produce(
                        topic,
                        key=key_bytes,
                        value=data,
                        callback=_cb,
                    )
                    producer.poll(0)
                    if delivered.wait(timeout=10):
                        if result["err"] is None:
                            return True
                        last_err = result["err"]
                    break
                except BufferError:
                    continue
            else:
                log.error(
                    "Producer queue still full after %.1fs on topic %s",
                    BUFFER_DRAIN_TIMEOUT_S, topic,
                )
        except KafkaException as exc:
            last_err = exc

        if attempt < retries:
            sleep_s = (backoff_ms / 1000.0) * (2 ** attempt)
            log.warning(
                "Publish to %s failed (attempt %d/%d): %s — retrying in %.2fs",
                topic, attempt + 1, retries + 1, last_err, sleep_s,
            )
            time.sleep(sleep_s)

    raise RuntimeError(f"publish to {topic} failed after {retries + 1} attempts: {last_err}")


# ---------------------------------------------------------------------------
# Health / readiness HTTP server (stdlib only — no extra dependency)
# ---------------------------------------------------------------------------
class _HealthHandler(BaseHTTPRequestHandler):
    """Serves /healthz, /readyz and /metrics.

    The probe state is read from the owning service via ``self.server.service``,
    so this handler holds no logic of its own.
    """

    # Suppress the default per-request stderr logging; we use structured logs.
    def log_message(self, fmt: str, *args: Any) -> None:  # noqa: A003
        log.debug("health: " + fmt, *args)

    def _write_json(self, status: int, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:  # noqa: N802 - stdlib naming
        service = getattr(self.server, "service", None)
        path = self.path.split("?", 1)[0]

        if path == "/healthz":
            healthy, detail = service.check_liveness()
            self._write_json(200 if healthy else 503, detail)
        elif path == "/readyz":
            ready, detail = service.check_readiness()
            self._write_json(200 if ready else 503, detail)
        elif path == "/metrics":
            self._write_json(200, service.metrics_snapshot())
        else:
            self._write_json(404, {"error": "not found", "path": path})


class HealthServer:
    """Runs the health HTTP server on a daemon thread.

    Daemon threads cannot block interpreter shutdown, so a stuck probe handler
    can never prevent the process from exiting on SIGTERM.
    """

    def __init__(self, service: "SafetyScoringService", port: int, host: str = "0.0.0.0"):
        self.service = service
        self.port = port
        self.host = host
        self._httpd: Optional[ThreadingHTTPServer] = None
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        self._httpd = ThreadingHTTPServer((self.host, self.port), _HealthHandler)
        self._httpd.service = self.service  # type: ignore[attr-defined]
        self._thread = threading.Thread(
            target=self._httpd.serve_forever,
            name="health-server",
            daemon=True,
        )
        self._thread.start()
        log.info("Health server listening on %s:%d", self.host, self.port)

    def stop(self) -> None:
        if self._httpd is not None:
            try:
                self._httpd.shutdown()
                self._httpd.server_close()
            except Exception as exc:  # noqa: BLE001
                log.error("Error stopping health server: %s", exc)
            finally:
                self._httpd = None
        if self._thread is not None:
            self._thread.join(timeout=5)
            self._thread = None


# ---------------------------------------------------------------------------
# Service
# ---------------------------------------------------------------------------
class SafetyScoringService:
    """Owns the Kafka consumer/producer lifecycle and the processing loop."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._shutdown = threading.Event()
        # Bounded LRU cache of per-vehicle state. OrderedDict + move_to_end gives
        # O(1) eviction of the least-recently-seen vehicle when the cap is hit,
        # preventing unbounded growth on large fleets.
        self._state: "OrderedDict[str, VehicleState]" = OrderedDict()

        # Health/readiness bookkeeping. last_poll_at is refreshed every loop
        # iteration so liveness can detect a consumer wedged inside poll().
        self._subscribed = False
        self._last_poll_at: float = time.time()
        self._started_at: float = time.time()
        self._metrics_lock = threading.Lock()
        self._metrics: Dict[str, int] = {
            "messages_processed": 0,
            "messages_skipped_null": 0,
            "messages_malformed": 0,
            "dlt_published": 0,
            "dlt_failed": 0,
            "publish_failures": 0,
            "alerts_published": 0,
        }

        self.consumer = Consumer(
            {
                **_common_kafka_conf(cfg),
                "group.id": cfg.consumer_group_id,
                "auto.offset.reset": cfg.auto_offset_reset,
                "enable.auto.commit": False,
                "session.timeout.ms": cfg.session_timeout_ms,
                "heartbeat.interval.ms": cfg.heartbeat_interval_ms,
                "max.poll.interval.ms": cfg.max_poll_interval_ms,
            }
        )
        self.producer = Producer(_common_kafka_conf(cfg))

    # -- metrics -----------------------------------------------------------
    def _incr(self, key: str, amount: int = 1) -> None:
        with self._metrics_lock:
            self._metrics[key] = self._metrics.get(key, 0) + amount

    def metrics_snapshot(self) -> Dict[str, Any]:
        with self._metrics_lock:
            snapshot = dict(self._metrics)
        snapshot["tracked_vehicles"] = len(self._state)
        snapshot["uptime_seconds"] = round(time.time() - self._started_at, 3)
        return snapshot

    # -- health ------------------------------------------------------------
    def check_liveness(self) -> Tuple[bool, Dict[str, Any]]:
        """Liveness: is the poll loop actually running?

        A consumer blocked inside poll() (e.g. a partitioned broker) keeps the
        process alive but makes no progress. Without this check Kubernetes would
        never restart such a pod.
        """
        stalled_for = time.time() - self._last_poll_at
        healthy = (
            not self._shutdown.is_set()
            and stalled_for <= self.cfg.health_stall_threshold_seconds
        )
        detail = {
            "status": "ok" if healthy else "unhealthy",
            "stalled_seconds": round(stalled_for, 3),
            "stall_threshold_seconds": self.cfg.health_stall_threshold_seconds,
            "shutting_down": self._shutdown.is_set(),
        }
        return healthy, detail

    def check_readiness(self) -> Tuple[bool, Dict[str, Any]]:
        """Readiness: can this instance accept work right now?"""
        ready = self._subscribed and not self._shutdown.is_set()
        detail = {
            "status": "ready" if ready else "not_ready",
            "subscribed": self._subscribed,
            "shutting_down": self._shutdown.is_set(),
        }
        return ready, detail

    # -- lifecycle ---------------------------------------------------------
    def request_shutdown(self, *_args) -> None:
        log.info("Shutdown requested — draining current work...")
        self._shutdown.set()

    def run(self) -> None:
        self.consumer.subscribe([self.cfg.input_topic])
        self._subscribed = True
        self._last_poll_at = time.time()
        log.info("Subscribed to %s (group=%s)", self.cfg.input_topic, self.cfg.consumer_group_id)

        warning = self.cfg.warn_on_retry_budget()
        if warning:
            log.warning(warning)

        health = HealthServer(self, self.cfg.health_server_port)
        health.start()

        try:
            while not self._shutdown.is_set():
                msg = self.consumer.poll(timeout=1.0)
                # Refresh the heartbeat on every iteration, including empty
                # polls, so liveness reflects real loop progress.
                self._last_poll_at = time.time()
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        continue
                    log.error("Consumer error: %s", msg.error())
                    continue
                self._handle_message(msg)
        finally:
            health.stop()
            self._shutdown_resources()

    def _shutdown_resources(self) -> None:
        log.info("Stopping consumer and flushing producer...")
        try:
            self.consumer.close()
        except Exception as exc:  # noqa: BLE001
            log.error("Error closing consumer: %s", exc)
        try:
            self.producer.flush(timeout=10)
        except Exception as exc:  # noqa: BLE001
            log.error("Error flushing producer: %s", exc)
        log.info("Shutdown complete.")

    # -- processing --------------------------------------------------------
    def _get_state(self, vehicle_id: str) -> VehicleState:
        """Fetch (or create) state for a vehicle, marking it most-recently-used."""
        state = self._state.get(vehicle_id)
        if state is None:
            state = VehicleState()
        self._state[vehicle_id] = state
        self._state.move_to_end(vehicle_id)
        return state

    def _evict_state(self) -> None:
        """Bound the state cache by TTL and by LRU cap."""
        now = time.time()

        # TTL sweep — drop vehicles idle for longer than state_ttl_seconds.
        if self.cfg.state_ttl_seconds > 0:
            expired = [
                vid
                for vid, st in self._state.items()
                if st.last_timestamp is not None
                and (now - st.last_timestamp) > self.cfg.state_ttl_seconds
            ]
            for vid in expired:
                del self._state[vid]
            if expired:
                log.debug("Evicted %d idle vehicle(s) by TTL", len(expired))

        # LRU cap — drop least-recently-seen vehicles beyond the cap.
        cap = self.cfg.max_tracked_vehicles
        while cap > 0 and len(self._state) > cap:
            evicted_id, _ = self._state.popitem(last=False)
            log.debug("Evicted vehicle %s by LRU cap", evicted_id)

    def _handle_message(self, msg) -> None:
        raw = msg.value()
        if raw is None:
            log.warning("Skipping null payload on partition %s offset %s", msg.partition(), msg.offset())
            self._incr("messages_skipped_null")
            self.consumer.commit(message=msg, asynchronous=False)
            return

        try:
            event = json.loads(raw.decode("utf-8"))
            if not isinstance(event, dict):
                raise ValueError("event payload is not a JSON object")
        except (json.JSONDecodeError, UnicodeDecodeError, ValueError) as exc:
            log.error("Malformed message at partition %s offset %s: %s", msg.partition(), msg.offset(), exc)
            self._incr("messages_malformed")
            if self._route_to_dlt(raw, exc):
                self.consumer.commit(message=msg, asynchronous=False)
            else:
                # DLT write failed — leave the offset uncommitted so Kafka
                # redelivers rather than silently dropping the message.
                log.error(
                    "DLT unavailable; not committing offset %s (message will be redelivered)",
                    msg.offset(),
                )
            return

        vehicle_id = str(event.get("vehicle_id", "unknown"))
        state = self._get_state(vehicle_id)
        scored = score_event(
            event,
            state,
            max_delta_window_ms=self.cfg.max_delta_window_ms,
        )
        key = scored["vehicle_id"] if scored["vehicle_id"] is not None else vehicle_id

        try:
            publish_with_retry(
                self.producer, self.cfg.scored_topic, str(key), scored,
                self.cfg.producer_retries, self.cfg.producer_retry_backoff_ms,
            )
            if scored["violations"] or scored["risk_level"] == "HIGH":
                publish_with_retry(
                    self.producer, self.cfg.alerts_topic, str(key), build_alert(scored),
                    self.cfg.producer_retries, self.cfg.producer_retry_backoff_ms,
                )
                self._incr("alerts_published")
        except RuntimeError as exc:
            log.error("Publishing failed for vehicle %s: %s — routing to DLT", key, exc)
            self._incr("publish_failures")
            if self._route_to_dlt(raw, exc):
                self.consumer.commit(message=msg, asynchronous=False)
            else:
                log.error(
                    "DLT unavailable; not committing offset %s (message will be redelivered)",
                    msg.offset(),
                )
            return

        # Update state and commit only after successful downstream publish.
        self._state[vehicle_id] = VehicleState(
            last_speed=scored["speed"],
            last_timestamp=time.time(),
        )
        self._state.move_to_end(vehicle_id)
        self._evict_state()
        self._incr("messages_processed")
        self.consumer.commit(message=msg, asynchronous=False)

    def _route_to_dlt(self, raw: Optional[bytes], exc: Exception) -> bool:
        """Publish a failed message to the dead-letter topic.

        Returns True if the message was safely handed to the DLT. Returns False
        if even the DLT write failed — the caller must then leave the offset
        uncommitted so the message is redelivered rather than lost.
        """
        payload = {
            "error": str(exc),
            "error_type": type(exc).__name__,
            "failed_at": _utc_now_iso(),
            "raw": raw.decode("utf-8", errors="replace") if raw is not None else None,
        }
        try:
            publish_with_retry(
                self.producer, self.cfg.dead_letter_topic, None, payload,
                self.cfg.producer_retries, self.cfg.producer_retry_backoff_ms,
            )
            self._incr("dlt_published")
            return True
        except RuntimeError as dlt_exc:
            log.error("Failed to route message to DLT: %s", dlt_exc)
            self._incr("dlt_failed")
            return False


def main() -> None:
    cfg = Config.from_env()
    service = SafetyScoringService(cfg)

    signal.signal(signal.SIGTERM, service.request_shutdown)
    signal.signal(signal.SIGINT, service.request_shutdown)

    service.run()


if __name__ == "__main__":
    try:
        main()
    except SystemExit as exc:
        log.error("%s", exc)
        sys.exit(1)
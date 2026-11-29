"""
Unit tests for the Driver Safety Scorer (driver_safety_scorer.py).

All Kafka I/O is mocked — these tests exercise the pure scoring logic and the
service's message-handling paths without a broker.
"""

import json
import time
from unittest import mock

import pytest

import driver_safety_scorer as app
from driver_safety_scorer import (
    Config,
    VehicleState,
    build_alert,
    classify_risk,
    score_event,
)


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------
@pytest.fixture
def base_event():
    return {
        "vehicle_id": "v-123",
        "speed": 60.0,
        "rpm": 2000.0,
        "lat": 12.97,
        "lon": 77.59,
    }


@pytest.fixture
def cfg():
    return Config(
        broker_url="localhost:9092",
        input_topic="vehicle-telemetry",
        scored_topic="scored",
        alerts_topic="alerts",
        dead_letter_topic="dlq",
        consumer_group_id="g1",
    )


def _make_msg(payload, partition=0, offset=0):
    """Build a fake confluent-kafka Message."""
    msg = mock.MagicMock()
    msg.value.return_value = json.dumps(payload).encode("utf-8")
    msg.partition.return_value = partition
    msg.offset.return_value = offset
    msg.error.return_value = None
    return msg


# ---------------------------------------------------------------------------
# classify_risk
# ---------------------------------------------------------------------------
class TestClassifyRisk:
    def test_high_below_50(self):
        assert classify_risk(0) == "HIGH"
        assert classify_risk(49) == "HIGH"

    def test_medium_between_50_and_79(self):
        assert classify_risk(50) == "MEDIUM"
        assert classify_risk(79) == "MEDIUM"

    def test_low_at_80_and_above(self):
        assert classify_risk(80) == "LOW"
        assert classify_risk(100) == "LOW"


# ---------------------------------------------------------------------------
# score_event — happy path & individual violations
# ---------------------------------------------------------------------------
class TestScoreEvent:
    def test_clean_event_scores_100_low(self, base_event):
        scored = score_event(base_event, VehicleState())
        assert scored["safety_score"] == 100
        assert scored["risk_level"] == "LOW"
        assert scored["violations"] == []
        assert scored["vehicle_id"] == "v-123"
        assert scored["processed_at"].endswith("Z")

    def test_overspeeding_deducts_8(self, base_event):
        base_event["speed"] = 90.0
        scored = score_event(base_event, VehicleState())
        assert scored["violations"] == ["OVERSPEEDING"]
        assert scored["safety_score"] == 92

    def test_extreme_speeding_deducts_15(self, base_event):
        base_event["speed"] = 120.0
        scored = score_event(base_event, VehicleState())
        assert scored["violations"] == ["EXTREME_SPEEDING"]
        assert scored["safety_score"] == 85

    def test_harsh_braking_explicit_deceleration(self, base_event):
        base_event["deceleration"] = -5.0
        scored = score_event(base_event, VehicleState())
        assert scored["violations"] == ["HARSH_BRAKING"]
        assert scored["safety_score"] == 88

    def test_harsh_braking_from_speed_drop(self, base_event):
        base_event["speed"] = 50.0
        state = VehicleState(last_speed=80.0, last_timestamp=time.time())  # 30 km/h drop
        scored = score_event(base_event, state)
        assert "HARSH_BRAKING" in scored["violations"]
        assert scored["safety_score"] == 88

    def test_rapid_acceleration_explicit(self, base_event):
        base_event["acceleration"] = 5.0
        scored = score_event(base_event, VehicleState())
        assert scored["violations"] == ["RAPID_ACCELERATION"]
        assert scored["safety_score"] == 93

    def test_rapid_acceleration_from_speed_jump(self, base_event):
        base_event["speed"] = 90.0
        # Delta logic only applies when the previous sample is recent, so the
        # state must carry a fresh timestamp.
        state = VehicleState(last_speed=60.0, last_timestamp=time.time())  # 30 km/h jump
        scored = score_event(base_event, state)
        assert "RAPID_ACCELERATION" in scored["violations"]
        # also overspeeding at 90
        assert "OVERSPEEDING" in scored["violations"]

    def test_high_rpm_deducts_4(self, base_event):
        base_event["rpm"] = 5000.0
        scored = score_event(base_event, VehicleState())
        assert scored["violations"] == ["HIGH_RPM"]
        assert scored["safety_score"] == 96

    def test_multiple_violations_stack(self, base_event):
        base_event["speed"] = 120.0   # -15
        base_event["rpm"] = 5000.0    # -4
        base_event["deceleration"] = -6.0  # -12
        scored = score_event(base_event, VehicleState())
        assert set(scored["violations"]) == {
            "EXTREME_SPEEDING", "HIGH_RPM", "HARSH_BRAKING",
        }
        assert scored["safety_score"] == 100 - 15 - 4 - 12

    def test_score_floored_at_zero(self, base_event):
        # Stack four distinct violations so the raw deduction set is well
        # defined and the score is clamped into [0, 100]:
        #   EXTREME_SPEEDING -15 + HIGH_RPM -4 + RAPID_ACCELERATION -7
        #   + HARSH_BRAKING -12  =  -38  ->  62  (still > 0)
        # The floor is asserted explicitly, and risk level is derived from the
        # clamped score rather than assumed.
        base_event["speed"] = 130.0          # EXTREME_SPEEDING -15
        base_event["rpm"] = 9000.0           # HIGH_RPM -4
        base_event["acceleration"] = 10.0    # RAPID_ACCELERATION -7
        base_event["deceleration"] = -12.0   # HARSH_BRAKING -12
        scored = score_event(base_event, VehicleState())
        assert set(scored["violations"]) == {
            "EXTREME_SPEEDING", "HIGH_RPM", "RAPID_ACCELERATION", "HARSH_BRAKING",
        }
        assert scored["safety_score"] == 100 - 15 - 4 - 7 - 12
        assert scored["safety_score"] >= 0
        assert scored["risk_level"] == "MEDIUM"

    def test_score_clamped_when_deductions_exceed_100(self, base_event):
        # Force the clamp path: patch the deduction table so the combined
        # penalty exceeds the initial score, verifying the floor at 0.
        base_event["speed"] = 130.0
        base_event["rpm"] = 9000.0
        base_event["acceleration"] = 10.0
        base_event["deceleration"] = -12.0
        huge = {k: 100 for k in app.DEDUCTIONS}
        with mock.patch.dict(app.DEDUCTIONS, huge, clear=False):
            scored = score_event(base_event, VehicleState())
        assert scored["safety_score"] == 0
        assert scored["risk_level"] == "HIGH"

    def test_missing_fields_default_safely(self):
        scored = score_event({"vehicle_id": "v-x"}, VehicleState())
        assert scored["speed"] == 0.0
        assert scored["rpm"] == 0.0
        assert scored["safety_score"] == 100
        assert scored["lat"] is None and scored["lon"] is None

    def test_non_numeric_values_ignored(self, base_event):
        base_event["speed"] = "fast"
        base_event["rpm"] = None
        scored = score_event(base_event, VehicleState())
        assert scored["safety_score"] == 100
        assert scored["violations"] == []


# ---------------------------------------------------------------------------
# build_alert
# ---------------------------------------------------------------------------
class TestBuildAlert:
    def test_alert_contains_expected_fields(self, base_event):
        base_event["speed"] = 120.0
        scored = score_event(base_event, VehicleState())
        alert = build_alert(scored)
        assert alert["vehicle_id"] == "v-123"
        assert alert["risk_level"] == scored["risk_level"]
        assert alert["violations"] == scored["violations"]
        # alerted_at is stamped at alert-emission time and is intentionally
        # distinct from the scored event's processed_at.
        assert alert["alerted_at"] != scored["processed_at"]
        assert alert["alerted_at"].endswith("Z")


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
class TestConfig:
    def test_from_env_missing_required_raises(self, monkeypatch):
        for key in app.REQUIRED_ENV:
            monkeypatch.delenv(key, raising=False)
        with pytest.raises(SystemExit):
            Config.from_env()

    def test_from_env_success(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BROKER_URL", "broker:9092")
        monkeypatch.setenv("INPUT_TOPIC", "in")
        monkeypatch.setenv("SCORED_TOPIC", "scored")
        monkeypatch.setenv("ALERTS_TOPIC", "alerts")
        monkeypatch.setenv("DEAD_LETTER_TOPIC", "dlq")
        monkeypatch.setenv("CONSUMER_GROUP_ID", "g1")
        cfg = Config.from_env()
        assert cfg.broker_url == "broker:9092"
        assert cfg.input_topic == "in"
        assert cfg.producer_retries == 5


# ---------------------------------------------------------------------------
# SafetyScoringService message handling (Kafka mocked)
# ---------------------------------------------------------------------------
class TestServiceHandling:
    @pytest.fixture
    def service(self, cfg):
        with mock.patch("driver_safety_scorer.Consumer"), mock.patch("driver_safety_scorer.Producer"):
            svc = app.SafetyScoringService(cfg)
        return svc

    def test_valid_message_publishes_scored_and_commits(self, service):
        service.producer = mock.MagicMock()
        msg = _make_msg({"vehicle_id": "v-1", "speed": 60, "rpm": 2000})
        with mock.patch("driver_safety_scorer.publish_with_retry", return_value=True) as pub:
            service._handle_message(msg)
        # only scored topic (no violations)
        assert pub.call_count == 1
        assert pub.call_args_list[0].args[1] == "scored"
        service.consumer.commit.assert_called_once()

    def test_violation_message_publishes_alert(self, service):
        service.producer = mock.MagicMock()
        msg = _make_msg({"vehicle_id": "v-1", "speed": 120, "rpm": 6000})
        with mock.patch("driver_safety_scorer.publish_with_retry", return_value=True) as pub:
            service._handle_message(msg)
        topics = [c.args[1] for c in pub.call_args_list]
        assert "scored" in topics
        assert "alerts" in topics

    def test_malformed_json_routed_to_dlt(self, service):
        service.producer = mock.MagicMock()
        msg = mock.MagicMock()
        msg.value.return_value = b"{not json"
        msg.partition.return_value = 0
        msg.offset.return_value = 1
        with mock.patch("driver_safety_scorer.publish_with_retry", return_value=True) as pub:
            service._handle_message(msg)
        assert pub.call_args_list[0].args[1] == "dlq"
        service.consumer.commit.assert_called_once()

    def test_publish_failure_routes_to_dlt(self, service):
        service.producer = mock.MagicMock()
        msg = _make_msg({"vehicle_id": "v-1", "speed": 60, "rpm": 2000})

        def _fail(*_a, **_k):
            raise RuntimeError("boom")

        with mock.patch("driver_safety_scorer.publish_with_retry", side_effect=_fail):
            with mock.patch.object(service, "_route_to_dlt") as dlt:
                service._handle_message(msg)
        dlt.assert_called_once()
        service.consumer.commit.assert_called_once()

    def test_null_payload_committed_without_publish(self, service):
        service.producer = mock.MagicMock()
        msg = mock.MagicMock()
        msg.value.return_value = None
        msg.partition.return_value = 0
        msg.offset.return_value = 2
        with mock.patch("driver_safety_scorer.publish_with_retry") as pub:
            service._handle_message(msg)
        pub.assert_not_called()
        service.consumer.commit.assert_called_once()


# ---------------------------------------------------------------------------
# publish_with_retry
# ---------------------------------------------------------------------------
class TestPublishWithRetry:
    def test_success_on_first_attempt(self):
        producer = mock.MagicMock()

        def _produce(topic, key=None, value=None, callback=None):
            callback(None, mock.MagicMock(topic=lambda: topic))

        producer.produce.side_effect = _produce
        ok = app.publish_with_retry(producer, "t", "k", {"a": 1}, retries=2, backoff_ms=1)
        assert ok is True

    def test_exhausts_retries_and_raises(self):
        producer = mock.MagicMock()

        def _produce(topic, key=None, value=None, callback=None):
            callback(RuntimeError("nope"), mock.MagicMock(topic=lambda: topic))

        producer.produce.side_effect = _produce
        with mock.patch("driver_safety_scorer.time.sleep"):
            with pytest.raises(RuntimeError):
                app.publish_with_retry(producer, "t", "k", {"a": 1}, retries=1, backoff_ms=1)


# ---------------------------------------------------------------------------
# B2 - DLT write failure must NOT commit (otherwise the message is lost)
# ---------------------------------------------------------------------------
class TestDltFailureDoesNotCommit:
    @pytest.fixture
    def service(self, cfg):
        with mock.patch("driver_safety_scorer.Consumer"), mock.patch("driver_safety_scorer.Producer"):
            return app.SafetyScoringService(cfg)

    def test_route_to_dlt_returns_true_on_success(self, service):
        service.producer = mock.MagicMock()
        with mock.patch("driver_safety_scorer.publish_with_retry", return_value=True):
            assert service._route_to_dlt(b"raw", RuntimeError("x")) is True

    def test_route_to_dlt_returns_false_when_dlt_write_fails(self, service):
        service.producer = mock.MagicMock()

        def _fail(*_a, **_k):
            raise RuntimeError("dlt down")

        with mock.patch("driver_safety_scorer.publish_with_retry", side_effect=_fail):
            assert service._route_to_dlt(b"raw", RuntimeError("x")) is False

    def test_malformed_and_dlt_ok_commits(self, service):
        """Malformed payload, DLT write succeeds -> offset committed."""
        service.producer = mock.MagicMock()
        msg = mock.MagicMock()
        msg.value.return_value = b"{not json"
        msg.partition.return_value = 0
        msg.offset.return_value = 1
        with mock.patch("driver_safety_scorer.publish_with_retry", return_value=True):
            service._handle_message(msg)
        service.consumer.commit.assert_called_once()

    def test_malformed_and_dlt_fails_does_not_commit(self, service):
        """Malformed payload, DLT write fails -> offset NOT committed (redelivered)."""
        service.producer = mock.MagicMock()
        msg = mock.MagicMock()
        msg.value.return_value = b"{not json"
        msg.partition.return_value = 0
        msg.offset.return_value = 1

        def _fail(*_a, **_k):
            raise RuntimeError("dlt down")

        with mock.patch("driver_safety_scorer.publish_with_retry", side_effect=_fail):
            service._handle_message(msg)
        service.consumer.commit.assert_not_called()

    def test_publish_failure_and_dlt_fails_does_not_commit(self, service):
        """Scored publish fails AND DLT fails -> offset NOT committed."""
        service.producer = mock.MagicMock()
        msg = _make_msg({"vehicle_id": "v-1", "speed": 60, "rpm": 2000})

        def _fail(*_a, **_k):
            raise RuntimeError("boom")

        with mock.patch("driver_safety_scorer.publish_with_retry", side_effect=_fail):
            service._handle_message(msg)
        service.consumer.commit.assert_not_called()


# ---------------------------------------------------------------------------
# B3 - bounded state cache (LRU cap + TTL)
# ---------------------------------------------------------------------------
class TestStateEviction:
    def _service(self, **overrides):
        cfg = Config(
            broker_url="localhost:9092",
            input_topic="in",
            scored_topic="scored",
            alerts_topic="alerts",
            dead_letter_topic="dlq",
            consumer_group_id="g1",
            **overrides,
        )
        with mock.patch("driver_safety_scorer.Consumer"), mock.patch("driver_safety_scorer.Producer"):
            return app.SafetyScoringService(cfg)

    def test_state_is_bounded_by_lru_cap(self):
        svc = self._service(max_tracked_vehicles=3, state_ttl_seconds=0)
        for i in range(10):
            svc._state[f"v-{i}"] = app.VehicleState(last_speed=1.0, last_timestamp=time.time())
            svc._state.move_to_end(f"v-{i}")
            svc._evict_state()
        assert len(svc._state) <= 3
        assert "v-9" in svc._state
        assert "v-0" not in svc._state

    def test_state_ttl_evicts_idle_vehicles(self):
        svc = self._service(max_tracked_vehicles=100, state_ttl_seconds=10)
        svc._state["stale"] = app.VehicleState(last_speed=1.0, last_timestamp=time.time() - 999)
        svc._state["fresh"] = app.VehicleState(last_speed=1.0, last_timestamp=time.time())
        svc._evict_state()
        assert "stale" not in svc._state
        assert "fresh" in svc._state

    def test_get_state_marks_most_recently_used(self):
        svc = self._service()
        svc._get_state("a")
        svc._get_state("b")
        svc._get_state("a")
        assert list(svc._state.keys())[-1] == "a"


# ---------------------------------------------------------------------------
# B4 - tick-to-tick deltas only within the delta window
# ---------------------------------------------------------------------------
class TestDeltaWindow:
    def test_large_time_gap_suppresses_braking_false_positive(self):
        state = app.VehicleState(last_speed=120.0, last_timestamp=time.time() - 600)
        scored = app.score_event(
            {"vehicle_id": "v-1", "speed": 80.0, "rpm": 2000},
            state,
            max_delta_window_ms=5000,
        )
        assert "HARSH_BRAKING" not in scored["violations"]

    def test_large_time_gap_suppresses_acceleration_false_positive(self):
        state = app.VehicleState(last_speed=20.0, last_timestamp=time.time() - 600)
        scored = app.score_event(
            {"vehicle_id": "v-1", "speed": 60.0, "rpm": 2000},
            state,
            max_delta_window_ms=5000,
        )
        assert "RAPID_ACCELERATION" not in scored["violations"]

    def test_recent_sample_still_detects_braking(self):
        state = app.VehicleState(last_speed=120.0, last_timestamp=time.time())
        scored = app.score_event(
            {"vehicle_id": "v-1", "speed": 80.0, "rpm": 2000},
            state,
            max_delta_window_ms=5000,
        )
        assert "HARSH_BRAKING" in scored["violations"]

    def test_explicit_deceleration_still_works_without_previous_sample(self):
        scored = app.score_event(
            {"vehicle_id": "v-1", "speed": 60.0, "rpm": 2000, "deceleration": -8.0},
            app.VehicleState(),
            max_delta_window_ms=5000,
        )
        assert "HARSH_BRAKING" in scored["violations"]


# ---------------------------------------------------------------------------
# B5 - zero is a real value, not "missing"
# ---------------------------------------------------------------------------
class TestZeroVsMissing:
    def test_speed_zero_is_treated_as_zero(self):
        scored = app.score_event({"vehicle_id": "v-1", "speed": 0, "rpm": 0}, app.VehicleState())
        assert scored["speed"] == 0.0
        assert scored["rpm"] == 0.0

    def test_missing_speed_defaults_to_zero(self):
        scored = app.score_event({"vehicle_id": "v-1"}, app.VehicleState())
        assert scored["speed"] == 0.0
        assert scored["rpm"] == 0.0

    def test_num_or_zero_preserves_negative_and_zero(self):
        assert app._num_or_zero(0) == 0.0
        assert app._num_or_zero(-5) == -5.0
        assert app._num_or_zero(None) == 0.0
        assert app._num_or_zero("bad") == 0.0


# ---------------------------------------------------------------------------
# B6 - alerted_at is emission time, distinct from processed_at
# ---------------------------------------------------------------------------
class TestAlertTimestamp:
    def test_alerted_at_is_set_and_distinct_field(self):
        scored = {
            "vehicle_id": "v-1",
            "risk_level": "HIGH",
            "safety_score": 10,
            "violations": ["EXTREME_SPEEDING"],
            "lat": 1.0,
            "lon": 2.0,
            "processed_at": "2020-01-01T00:00:00Z",
        }
        alert = app.build_alert(scored)
        assert "alerted_at" in alert
        assert alert["alerted_at"] != scored["processed_at"]
        assert alert["alerted_at"].endswith("Z")


# ---------------------------------------------------------------------------
# R4 - health, readiness and metrics
# ---------------------------------------------------------------------------
def _make_service(**overrides):
    """Build a service with Kafka mocked out."""
    cfg = Config(
        broker_url="localhost:9092",
        input_topic="in",
        scored_topic="scored",
        alerts_topic="alerts",
        dead_letter_topic="dlq",
        consumer_group_id="g1",
        **overrides,
    )
    with mock.patch("driver_safety_scorer.Consumer"), mock.patch("driver_safety_scorer.Producer"):
        return app.SafetyScoringService(cfg)


class TestLiveness:
    def test_liveness_ok_when_loop_is_fresh(self):
        svc = _make_service(health_stall_threshold_seconds=60)
        svc._last_poll_at = time.time()
        healthy, detail = svc.check_liveness()
        assert healthy is True
        assert detail["status"] == "ok"

    def test_liveness_fails_when_poll_loop_is_stalled(self):
        """A consumer wedged inside poll() must be reported unhealthy."""
        svc = _make_service(health_stall_threshold_seconds=10)
        svc._last_poll_at = time.time() - 999
        healthy, detail = svc.check_liveness()
        assert healthy is False
        assert detail["status"] == "unhealthy"
        assert detail["stalled_seconds"] > 10

    def test_liveness_fails_while_shutting_down(self):
        svc = _make_service()
        svc._shutdown.set()
        healthy, _ = svc.check_liveness()
        assert healthy is False


class TestReadiness:
    def test_not_ready_before_subscribe(self):
        svc = _make_service()
        ready, detail = svc.check_readiness()
        assert ready is False
        assert detail["subscribed"] is False

    def test_ready_after_subscribe(self):
        svc = _make_service()
        svc._subscribed = True
        ready, detail = svc.check_readiness()
        assert ready is True
        assert detail["status"] == "ready"

    def test_not_ready_during_shutdown(self):
        svc = _make_service()
        svc._subscribed = True
        svc._shutdown.set()
        ready, _ = svc.check_readiness()
        assert ready is False


class TestMetrics:
    def test_metrics_snapshot_has_expected_keys(self):
        svc = _make_service()
        snap = svc.metrics_snapshot()
        for key in (
            "messages_processed",
            "messages_malformed",
            "messages_skipped_null",
            "dlt_published",
            "dlt_failed",
            "publish_failures",
            "alerts_published",
            "tracked_vehicles",
            "uptime_seconds",
        ):
            assert key in snap, f"missing metric: {key}"

    def test_metrics_start_at_zero(self):
        svc = _make_service()
        snap = svc.metrics_snapshot()
        assert snap["messages_processed"] == 0
        assert snap["dlt_failed"] == 0
        assert snap["tracked_vehicles"] == 0

    def test_metrics_counters_increment(self):
        svc = _make_service()
        svc._incr("messages_processed")
        svc._incr("messages_processed")
        svc._incr("dlt_failed", 3)
        snap = svc.metrics_snapshot()
        assert snap["messages_processed"] == 2
        assert snap["dlt_failed"] == 3

    def test_tracked_vehicles_reflects_state_size(self):
        svc = _make_service()
        svc._state["v-1"] = app.VehicleState(last_speed=1.0, last_timestamp=time.time())
        svc._state["v-2"] = app.VehicleState(last_speed=1.0, last_timestamp=time.time())
        assert svc.metrics_snapshot()["tracked_vehicles"] == 2


class TestHealthServer:
    def test_server_binds_and_serves_endpoints(self):
        """End-to-end: start the server, hit each route over real HTTP."""
        import urllib.request

        svc = _make_service()
        svc._subscribed = True
        svc._last_poll_at = time.time()

        server = app.HealthServer(svc, port=0, host="127.0.0.1")
        server.start()
        try:
            port = server._httpd.server_address[1]

            def get(path):
                with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as resp:
                    return resp.status, json.loads(resp.read())

            status, body = get("/healthz")
            assert status == 200 and body["status"] == "ok"

            status, body = get("/readyz")
            assert status == 200 and body["status"] == "ready"

            status, body = get("/metrics")
            assert status == 200 and "messages_processed" in body
        finally:
            server.stop()

    def test_unknown_path_returns_404(self):
        import urllib.error
        import urllib.request

        svc = _make_service()
        server = app.HealthServer(svc, port=0, host="127.0.0.1")
        server.start()
        try:
            port = server._httpd.server_address[1]
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/nope", timeout=5)
                raise AssertionError("expected HTTP 404")
            except urllib.error.HTTPError as exc:
                assert exc.code == 404
        finally:
            server.stop()

    def test_healthz_reports_503_when_stalled(self):
        import urllib.error
        import urllib.request

        svc = _make_service(health_stall_threshold_seconds=1)
        svc._last_poll_at = time.time() - 999
        server = app.HealthServer(svc, port=0, host="127.0.0.1")
        server.start()
        try:
            port = server._httpd.server_address[1]
            try:
                urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=5)
                raise AssertionError("expected HTTP 503")
            except urllib.error.HTTPError as exc:
                assert exc.code == 503
        finally:
            server.stop()

    def test_server_thread_is_daemon(self):
        svc = _make_service()
        server = app.HealthServer(svc, port=0, host="127.0.0.1")
        server.start()
        try:
            assert server._thread.daemon is True
        finally:
            server.stop()

    def test_stop_is_idempotent(self):
        svc = _make_service()
        server = app.HealthServer(svc, port=0, host="127.0.0.1")
        server.start()
        server.stop()
        server.stop()  # must not raise


# ---------------------------------------------------------------------------
# R1 - consumer poll / heartbeat tuning
# ---------------------------------------------------------------------------
class TestPollTuning:
    def test_poll_and_heartbeat_reach_consumer_config(self):
        cfg = Config(
            broker_url="localhost:9092",
            input_topic="in",
            scored_topic="scored",
            alerts_topic="alerts",
            dead_letter_topic="dlq",
            consumer_group_id="g1",
            max_poll_interval_ms=123456,
            heartbeat_interval_ms=2222,
        )
        with mock.patch("driver_safety_scorer.Consumer") as mock_consumer:
            app.SafetyScoringService(cfg)
        passed = mock_consumer.call_args[0][0]
        assert passed["max.poll.interval.ms"] == 123456
        assert passed["heartbeat.interval.ms"] == 2222

    def test_retry_budget_warning_fires_when_budget_exceeds_poll_interval(self):
        cfg = Config(
            broker_url="b", input_topic="i", scored_topic="s", alerts_topic="a",
            dead_letter_topic="d", consumer_group_id="g",
            producer_retries=5,
            producer_retry_backoff_ms=500,
            max_poll_interval_ms=1000,  # absurdly small vs the retry budget
        )
        warning = cfg.warn_on_retry_budget()
        assert warning is not None
        assert "max.poll.interval.ms" in warning

    def test_retry_budget_warning_silent_when_budget_fits(self):
        cfg = Config(
            broker_url="b", input_topic="i", scored_topic="s", alerts_topic="a",
            dead_letter_topic="d", consumer_group_id="g",
            producer_retries=1,
            producer_retry_backoff_ms=10,
            max_poll_interval_ms=300000,
        )
        assert cfg.warn_on_retry_budget() is None


class TestHealthConfigDefaults:
    def test_health_defaults_present(self):
        cfg = Config(
            broker_url="b", input_topic="i", scored_topic="s", alerts_topic="a",
            dead_letter_topic="d", consumer_group_id="g",
        )
        assert cfg.health_server_port == 8080
        assert cfg.health_stall_threshold_seconds == 60
        assert cfg.max_poll_interval_ms == 300000
        assert cfg.heartbeat_interval_ms == 3000

    def test_health_env_vars_parsed(self, monkeypatch):
        monkeypatch.setenv("KAFKA_BROKER_URL", "b")
        monkeypatch.setenv("INPUT_TOPIC", "i")
        monkeypatch.setenv("SCORED_TOPIC", "s")
        monkeypatch.setenv("ALERTS_TOPIC", "a")
        monkeypatch.setenv("DEAD_LETTER_TOPIC", "d")
        monkeypatch.setenv("CONSUMER_GROUP_ID", "g")
        monkeypatch.setenv("HEALTH_SERVER_PORT", "9090")
        monkeypatch.setenv("HEALTH_STALL_THRESHOLD_SECONDS", "30")
        monkeypatch.setenv("MAX_POLL_INTERVAL_MS", "120000")
        monkeypatch.setenv("HEARTBEAT_INTERVAL_MS", "1500")
        cfg = Config.from_env()
        assert cfg.health_server_port == 9090
        assert cfg.health_stall_threshold_seconds == 30
        assert cfg.max_poll_interval_ms == 120000
        assert cfg.heartbeat_interval_ms == 1500


# ---------------------------------------------------------------------------
# healthcheck.py - the Docker HEALTHCHECK probe
# ---------------------------------------------------------------------------
class TestHealthcheckScript:
    def test_probe_returns_true_against_live_server(self):
        import healthcheck

        svc = _make_service()
        svc._subscribed = True
        svc._last_poll_at = time.time()
        server = app.HealthServer(svc, port=0, host="127.0.0.1")
        server.start()
        try:
            port = str(server._httpd.server_address[1])
            assert healthcheck.probe(port) is True
        finally:
            server.stop()

    def test_probe_returns_false_when_nothing_listening(self):
        import healthcheck

        # Port 1 is privileged and almost certainly closed.
        assert healthcheck.probe("1", timeout=1) is False

    def test_probe_returns_false_for_unparseable_port(self):
        import healthcheck

        assert healthcheck.probe("not-a-port", timeout=1) is False

    def test_main_exits_nonzero_when_unreachable(self, monkeypatch):
        import healthcheck

        monkeypatch.setenv("HEALTH_SERVER_PORT", "1")
        assert healthcheck.main() == 1

    def test_main_exits_zero_against_live_server(self, monkeypatch):
        import healthcheck

        svc = _make_service()
        svc._last_poll_at = time.time()
        server = app.HealthServer(svc, port=0, host="127.0.0.1")
        server.start()
        try:
            monkeypatch.setenv("HEALTH_SERVER_PORT", str(server._httpd.server_address[1]))
            assert healthcheck.main() == 0
        finally:
            server.stop()

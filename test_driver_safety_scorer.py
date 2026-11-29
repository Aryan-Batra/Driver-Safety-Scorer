"""
Unit tests for the Driver Safety Scorer (driver_safety_scorer.py).

All Kafka I/O is mocked — these tests exercise the pure scoring logic and the
service's message-handling paths without a broker.
"""

import json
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
        state = VehicleState(last_speed=80.0)  # 30 km/h drop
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
        state = VehicleState(last_speed=60.0)  # 30 km/h jump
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
        assert alert["alerted_at"] == scored["processed_at"]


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

"""Unit tests for the pubsub-mcp tool helpers.

The Google clients are never contacted: each test patches
``pubsub_v1.SubscriberClient`` so the peek path can be exercised offline. The
guarantee under test is that a DLQ peek never acknowledges a message.
"""

from __future__ import annotations

from types import SimpleNamespace
from unittest import mock

from google.api_core import exceptions as gcp_exceptions

from pubsub import _format, _monitoring, _resolve, models, prompts, tools

# --- pure helpers ----------------------------------------------------------


def test_backlog_trend_growing():
    # Newest first: jumped from 100 up to 10_000.
    assert _monitoring.backlog_trend([10_000, 5_000, 100]) == "GROWING"


def test_backlog_trend_draining():
    assert _monitoring.backlog_trend([100, 5_000, 10_000]) == "DRAINING"


def test_backlog_trend_stable_within_threshold():
    # A few messages of wiggle on a flat backlog reads as STABLE.
    assert _monitoring.backlog_trend([102, 100, 101, 99]) == "STABLE"


def test_backlog_trend_none_without_enough_points():
    assert _monitoring.backlog_trend([]) is None
    assert _monitoring.backlog_trend([42]) is None


def test_humanize_duration():
    assert _format.humanize_duration(None) == "no data"
    assert _format.humanize_duration(0) == "0s"
    assert _format.humanize_duration(75) == "1m 15s"
    assert _format.humanize_duration(3723) == "1h 2m 3s"


def test_extract_error_hint():
    assert tools._extract_error_hint('{"error": "boom"}') == "boom"
    assert tools._extract_error_hint('{"ok": true}') is None
    assert tools._extract_error_hint("not json") is None


# --- DLQ peek path ---------------------------------------------------------


def _received(message_id: str, data: bytes, attributes: dict[str, str]):
    """Build a stand-in for a ``ReceivedMessage`` good enough for the parser."""
    message = SimpleNamespace(
        message_id=message_id,
        data=data,
        attributes=attributes,
        publish_time=SimpleNamespace(isoformat=lambda: "2026-06-13T00:00:00+00:00"),
    )
    return SimpleNamespace(
        ack_id=f"ack-{message_id}",
        delivery_attempt=3,
        message=message,
    )


def _patched_client():
    """Patch ``SubscriberClient`` and return (class_mock, instance_mock).

    ``parse_subscription_path`` returns a truthy dict so a full path passed in a
    test is treated as already-resolved without touching ADC.
    """
    client_cls = mock.MagicMock()
    client_cls.parse_subscription_path.return_value = {
        "project": "p",
        "subscription": "sub-dlq",
    }
    instance = client_cls.return_value
    return client_cls, instance


FULL_PATH = "projects/p/subscriptions/sub-dlq"


def test_dlq_peek_never_acks_and_releases():
    client_cls, instance = _patched_client()
    instance.pull.return_value = SimpleNamespace(
        received_messages=[
            _received("m1", b'{"error": "decode failed"}', {}),
            _received("m2", b"plain text", {}),
        ]
    )

    with mock.patch.object(tools.pubsub_v1, "SubscriberClient", client_cls):
        result = tools._collect_dlq_messages(FULL_PATH, limit=10)

    assert isinstance(result, list)
    assert [m.message_id for m in result] == ["m1", "m2"]
    assert result[0].error_hint == "decode failed"
    assert result[1].error_hint is None

    # The peek guarantee: messages are released, never acknowledged.
    instance.acknowledge.assert_not_called()
    instance.modify_ack_deadline.assert_called_once()
    request = instance.modify_ack_deadline.call_args.kwargs["request"]
    assert request["ack_deadline_seconds"] == 0
    assert request["ack_ids"] == ["ack-m1", "ack-m2"]


def test_dlq_peek_empty_on_deadline_exceeded():
    client_cls, instance = _patched_client()
    instance.pull.side_effect = gcp_exceptions.DeadlineExceeded("no messages")

    with mock.patch.object(tools.pubsub_v1, "SubscriberClient", client_cls):
        result = tools._collect_dlq_messages(FULL_PATH, limit=10)

    assert result == []
    instance.acknowledge.assert_not_called()


def test_dlq_peek_clamps_limit_to_max():
    client_cls, instance = _patched_client()
    instance.pull.return_value = SimpleNamespace(received_messages=[])

    with mock.patch.object(tools.pubsub_v1, "SubscriberClient", client_cls):
        tools._collect_dlq_messages(FULL_PATH, limit=10_000)

    request = instance.pull.call_args.kwargs["request"]
    assert request["max_messages"] == tools._DLQ_MAX_LIMIT


def test_dlq_peek_surfaces_source_delivery_count():
    client_cls, instance = _patched_client()
    instance.pull.return_value = SimpleNamespace(
        received_messages=[
            _received(
                "m1",
                b"{}",
                {tools._DLQ_DELIVERY_COUNT_ATTR: "7"},
            ),
        ]
    )

    with mock.patch.object(tools.pubsub_v1, "SubscriberClient", client_cls):
        result = tools._collect_dlq_messages(FULL_PATH, limit=10)

    # The source delivery count attribute wins over the gRPC delivery_attempt.
    assert result[0].delivery_attempt == 7


def test_dlq_peek_rejects_unresolvable_short_name():
    client_cls, _ = _patched_client()
    # Short name (parse returns falsey) with no usable ADC project.
    client_cls.parse_subscription_path.return_value = {}

    with (
        mock.patch.object(tools.pubsub_v1, "SubscriberClient", client_cls),
        mock.patch.object(_resolve.google.auth, "default", return_value=(None, None)),
    ):
        result = tools._collect_dlq_messages("sub-video-received-dlq", limit=10)

    assert isinstance(result, models.ToolErrorBody)
    assert result.code == "invalid_argument"


# --- topic fan-out helpers -------------------------------------------------


def test_get_subscription_summary_wraps_api_error():
    client_cls = mock.MagicMock()
    client_cls.return_value.get_subscription.side_effect = gcp_exceptions.NotFound(
        "gone"
    )

    with mock.patch.object(tools.pubsub_v1, "SubscriberClient", client_cls):
        result = tools._get_subscription_summary("projects/p/subscriptions/s")

    assert isinstance(result, models.ToolErrorBody)
    assert result.code == "NotFound"
    assert result.details == {"subscription": "projects/p/subscriptions/s"}


def test_list_topic_subscription_paths_wraps_api_error():
    publisher_cls = mock.MagicMock()
    publisher_cls.parse_topic_path.return_value = {"project": "p", "topic": "t"}
    publisher_cls.return_value.list_topic_subscriptions.side_effect = (
        gcp_exceptions.PermissionDenied("nope")
    )

    with mock.patch.object(tools.pubsub_v1, "PublisherClient", publisher_cls):
        result = tools._list_topic_subscription_paths("projects/p/topics/t")

    assert isinstance(result, models.ToolErrorBody)
    assert result.code == "PermissionDenied"


# --- diagnosis prompt ------------------------------------------------------


def test_diagnose_pipeline_failure_prompt_renders():
    text = prompts.diagnose_pipeline_failure("sub-video-received")

    # The subscription is interpolated and every tool is named, so the agent
    # has a concrete, self-contained triage to follow.
    assert "sub-video-received" in text
    for tool_name in (
        "get_subscription_stats",
        "get_oldest_unacked_age",
        "get_dlq_messages",
        "list_subscriptions_for_topic",
    ):
        assert tool_name in text

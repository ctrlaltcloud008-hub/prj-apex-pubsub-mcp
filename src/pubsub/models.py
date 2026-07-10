from __future__ import annotations

from typing import Literal

from pydantic import fields, main


class ToolErrorBody(main.BaseModel):
    """Error body returned by a tool on failure.

    The ``code`` identifies the error category so clients can handle
    specific failures programmatically. ``message`` is a human-readable
    description. ``details`` carries additional context when available.
    """

    code: str
    message: str
    details: dict[str, str] = fields.Field(default_factory=dict)


class DeadLetterPolicy(main.BaseModel):
    """Dead-letter configuration attached to a subscription."""

    dead_letter_topic: str
    max_delivery_attempts: int | None = None


class SubscriptionConfig(main.BaseModel):
    """Static configuration of a Pub/Sub subscription.

    Sourced from the Pub/Sub Admin API (``get_subscription``).
    """

    name: str
    topic: str
    ack_deadline_seconds: int
    retain_acked_messages: bool
    message_retention_duration_seconds: float | None = None
    delivery_type: str
    push_endpoint: str | None = None
    dead_letter_policy: DeadLetterPolicy | None = None


class SubscriptionSummary(main.BaseModel):
    """A subscription attached to a topic, summarised for listing.

    A trimmed view of :class:`SubscriptionConfig` carrying just the fields
    useful when scanning a topic's subscriptions. Sourced from the Pub/Sub
    Admin API.
    """

    name: str
    delivery_type: str
    ack_deadline_seconds: int
    dead_letter_policy: DeadLetterPolicy | None = None


class SubscriptionStats(main.BaseModel):
    """Live backlog stats for a subscription.

    Sourced from Cloud Monitoring time-series metrics. Fields are
    ``None`` when the corresponding metric has no recent data point.

    ``backlog_trend`` is the most diagnostic signal: a static backlog is far
    less alarming than one growing fast. It is derived by comparing the oldest
    and newest ``num_undelivered_messages`` points in the lookback window and is
    ``None`` when there are too few points to establish a direction.
    """

    num_undelivered_messages: int | None = None
    oldest_unacked_message_age_seconds: float | None = None
    num_retained_acked_messages: int | None = None
    backlog_trend: Literal["GROWING", "DRAINING", "STABLE"] | None = None


class SubscriptionReport(main.BaseModel):
    """Combined configuration and live stats for a subscription."""

    config: SubscriptionConfig
    stats: SubscriptionStats


class OldestUnackedAgeReport(main.BaseModel):
    """Age of the oldest unacknowledged message on a subscription.

    ``age_seconds`` is ``None`` when Cloud Monitoring has no recent data point.
    ``exceeds_ack_deadline`` flags when the age is past the subscription's ack
    deadline, indicating messages are expiring and being redelivered.
    """

    age_seconds: float | None = None
    age_human: str
    exceeds_ack_deadline: bool
    ack_deadline_seconds: int


class DLQMessage(main.BaseModel):
    """A single message peeked from a dead-letter subscription.

    Pulled without acking, so the message remains in the DLQ. ``delivery_attempt``
    and ``first_delivery_time`` are read from the ``CloudPubSubDeadLetterSource*``
    attributes that Pub/Sub stamps on dead-lettered messages, falling back to the
    gRPC delivery attempt and the message publish time respectively.
    """

    message_id: str
    delivery_attempt: int
    first_delivery_time: str
    publish_time: str
    data_preview: str
    attributes: dict[str, str] = fields.Field(default_factory=dict)
    error_hint: str | None = None

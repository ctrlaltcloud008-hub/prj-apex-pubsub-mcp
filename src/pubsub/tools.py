from __future__ import annotations

import asyncio
import contextlib
import json

from fastmcp import Context
from fastmcp.utilities import tasks
from google.api_core import exceptions as gcp_exceptions
from google.cloud import monitoring_v3, pubsub_v1
from mcp import types

import pubsub
from pubsub import _format, _monitoring, _resolve, models

_READONLY_ANNOTATIONS = types.ToolAnnotations(
    readOnlyHint=True,
    openWorldHint=True,
)

# Attributes Pub/Sub stamps on a message when it forwards it to a dead-letter
# topic. They carry provenance the message itself does not (the source delivery
# count and the original publish time on the source topic).
_DLQ_DELIVERY_COUNT_ATTR = "CloudPubSubDeadLetterSourceDeliveryCount"
_DLQ_SOURCE_PUBLISH_TIME_ATTR = "CloudPubSubDeadLetterSourceTopicPublishTime"

# Hard cap on messages pulled per peek, and the default when unspecified.
_DLQ_MAX_LIMIT = 50
_DLQ_DEFAULT_LIMIT = 10

# How long a peek pull waits for messages before concluding the DLQ is empty.
# A DLQ is often empty, so this bounds the long-poll the server would otherwise
# hold open for the full RPC deadline.
_DLQ_PULL_TIMEOUT_SECONDS = 10

# First N characters of the decoded payload to surface as a preview.
_DLQ_PREVIEW_CHARS = 500


@pubsub.mcp.tool(
    annotations=_READONLY_ANNOTATIONS,
    tags=["subscription"],
    timeout=120,
    task=tasks.TaskConfig(mode="optional"),
)
async def get_subscription_stats(
    subscription: str,
    ctx: Context,
) -> models.SubscriptionReport | models.ToolErrorBody:
    """Read a subscription's configuration and live backlog stats.

    ``subscription`` may be a short name (e.g. ``sub-video-received``) or
    a full resource path of the form ``projects/{project}/subscriptions/{id}``;
    a short name is qualified with the project from Application Default
    Credentials. Configuration is read from the Pub/Sub Admin API; backlog
    stats (including the backlog trend) are read from Cloud Monitoring.
    """
    await ctx.info(f"Reading subscription stats for {subscription!r}")
    # The Google clients are blocking gRPC; run them off the event loop.
    report = await asyncio.to_thread(_collect_subscription_report, subscription)
    if isinstance(report, models.ToolErrorBody):
        await ctx.warning(f"get_subscription_stats failed: {report.message}")
    return report


@pubsub.mcp.tool(
    annotations=_READONLY_ANNOTATIONS,
    tags=["subscription"],
    timeout=120,
    task=tasks.TaskConfig(mode="optional"),
)
async def get_oldest_unacked_age(
    subscription: str,
    ctx: Context,
) -> models.OldestUnackedAgeReport | models.ToolErrorBody:
    """Report the age of the oldest unacknowledged message.

    ``subscription`` may be a short name (e.g. ``sub-video-received``) or
    a full resource path of the form ``projects/{project}/subscriptions/{id}``;
    a short name is qualified with the project from Application Default
    Credentials. The age is read from Cloud Monitoring and flagged when
    it exceeds the subscription's ack deadline, which indicates messages
    are expiring and being redelivered.
    """
    await ctx.info(f"Reading oldest unacked age for {subscription!r}")
    # The Google clients are blocking gRPC; run them off the event loop.
    report = await asyncio.to_thread(
        _collect_subscription_report,
        subscription,
    )
    if isinstance(report, models.ToolErrorBody):
        await ctx.warning(f"get_oldest_unacked_age failed: {report.message}")
        return report

    age_seconds = report.stats.oldest_unacked_message_age_seconds
    ack_deadline_seconds = report.config.ack_deadline_seconds

    return models.OldestUnackedAgeReport(
        age_seconds=age_seconds,
        age_human=_format.humanize_duration(age_seconds),
        exceeds_ack_deadline=(
            age_seconds is not None and age_seconds > ack_deadline_seconds
        ),
        ack_deadline_seconds=ack_deadline_seconds,
    )


def _collect_subscription_report(
    subscription: str,
) -> models.SubscriptionReport | models.ToolErrorBody:
    resolved = _resolve.resolve_subscription_path(subscription)
    if isinstance(resolved, models.ToolErrorBody):
        return resolved
    subscription = resolved

    parsed = pubsub_v1.SubscriberClient.parse_subscription_path(subscription)
    project = parsed["project"]
    subscription_id = parsed["subscription"]

    try:
        sub = pubsub_v1.SubscriberClient().get_subscription(
            subscription=subscription,
        )
    except gcp_exceptions.GoogleAPICallError as exc:
        return models.ToolErrorBody(
            code=type(exc).__name__,
            message=str(exc),
            details={"subscription": subscription},
        )

    delivery_type, push_endpoint = _format.delivery_type(sub)
    dead_letter_policy = _format.dead_letter_policy(sub)

    config = models.SubscriptionConfig(
        name=sub.name,
        topic=sub.topic,
        ack_deadline_seconds=sub.ack_deadline_seconds,
        retain_acked_messages=sub.retain_acked_messages,
        message_retention_duration_seconds=(
            sub.message_retention_duration.total_seconds()
        ),
        delivery_type=delivery_type,
        push_endpoint=push_endpoint,
        dead_letter_policy=dead_letter_policy,
    )

    try:
        monitoring = monitoring_v3.MetricServiceClient()
        backlog_points = _monitoring.metric_points(
            monitoring, project, subscription_id, "num_undelivered_messages"
        )
        stats = models.SubscriptionStats(
            num_undelivered_messages=backlog_points[0] if backlog_points else None,
            oldest_unacked_message_age_seconds=_monitoring.latest_metric(
                monitoring,
                project,
                subscription_id,
                "oldest_unacked_message_age",
            ),
            num_retained_acked_messages=_monitoring.latest_metric(
                monitoring,
                project,
                subscription_id,
                "num_retained_acked_messages",
            ),
            backlog_trend=_monitoring.backlog_trend(backlog_points),
        )
    except gcp_exceptions.GoogleAPICallError as exc:
        return models.ToolErrorBody(
            code=type(exc).__name__,
            message=f"failed to read backlog stats from Cloud Monitoring: {exc}",
            details={"subscription": subscription},
        )

    return models.SubscriptionReport(config=config, stats=stats)


@pubsub.mcp.tool(
    annotations=_READONLY_ANNOTATIONS,
    tags=["subscription"],
    timeout=120,
    task=tasks.TaskConfig(mode="optional"),
)
async def get_dlq_messages(
    subscription: str, ctx: Context, limit: int = _DLQ_DEFAULT_LIMIT
) -> models.ToolErrorBody | list[models.DLQMessage]:
    """Peek at messages in a dead-letter subscription without acking them.

    ``subscription`` may be a short name or a full resource path of the form
    ``projects/{project}/subscriptions/{id}`` and should name the DLQ
    subscription (e.g. ``sub-video-received-dlq``); a short name is qualified
    with the project from Application Default Credentials. Up to
    ``limit`` messages (default 10, capped at 50) are pulled and then released
    back to the subscription, so this is a non-destructive peek.
    Each message is returned with its delivery attempt count, first delivery
    time, a payload preview, and an ``error_hint`` extracted
    from the payload when present.
    """
    await ctx.info(f"Peeking up to {limit} message(s) in DLQ {subscription!r}")
    # The Google clients are blocking gRPC; run them off the event loop.
    result = await asyncio.to_thread(_collect_dlq_messages, subscription, limit)
    if isinstance(result, models.ToolErrorBody):
        await ctx.warning(f"get_dlq_messages failed: {result.message}")
    else:
        await ctx.info(f"Peeked {len(result)} message(s); none acknowledged")
    return result


def _collect_dlq_messages(
    subscription: str, limit: int
) -> models.ToolErrorBody | list[models.DLQMessage]:
    resolved = _resolve.resolve_subscription_path(subscription)
    if isinstance(resolved, models.ToolErrorBody):
        return resolved
    subscription = resolved

    # Clamp to a sane range rather than failing: a peek with an out-of-range
    # limit still has an obvious correct behaviour.
    limit = max(1, min(limit, _DLQ_MAX_LIMIT))

    client = pubsub_v1.SubscriberClient()
    try:
        response = client.pull(
            request={"subscription": subscription, "max_messages": limit},
            timeout=_DLQ_PULL_TIMEOUT_SECONDS,
        )
    except (gcp_exceptions.DeadlineExceeded, gcp_exceptions.RetryError):
        # No messages arrived within the poll window: the DLQ is empty.
        return []
    except gcp_exceptions.GoogleAPICallError as exc:
        return models.ToolErrorBody(
            code=type(exc).__name__,
            message=str(exc),
            details={"subscription": subscription},
        )

    received = response.received_messages
    messages = [_to_dlq_message(rm) for rm in received]

    # Release the messages immediately so they stay in the DLQ and are not held
    # for the ack deadline. Best-effort: if this fails they redeliver anyway.
    ack_ids = [rm.ack_id for rm in received]
    if ack_ids:
        with contextlib.suppress(gcp_exceptions.GoogleAPICallError):
            client.modify_ack_deadline(
                request={
                    "subscription": subscription,
                    "ack_ids": ack_ids,
                    "ack_deadline_seconds": 0,
                }
            )

    return messages


def _to_dlq_message(
    received: pubsub_v1.types.ReceivedMessage,
) -> models.DLQMessage:
    message = received.message
    attributes = dict(message.attributes)
    data = message.data.decode("utf-8", errors="replace")

    # Prefer the source delivery count Pub/Sub stamped on dead-lettering; fall
    # back to the gRPC delivery attempt (set when a dead-letter policy exists).
    count_attr = attributes.get(_DLQ_DELIVERY_COUNT_ATTR)
    if count_attr is not None and count_attr.isdigit():
        delivery_attempt = int(count_attr)
    else:
        delivery_attempt = received.delivery_attempt

    publish_time = message.publish_time.isoformat()
    first_delivery_time = attributes.get(
        _DLQ_SOURCE_PUBLISH_TIME_ATTR,
        publish_time,
    )

    return models.DLQMessage(
        message_id=message.message_id,
        delivery_attempt=delivery_attempt,
        first_delivery_time=first_delivery_time,
        publish_time=publish_time,
        data_preview=data[:_DLQ_PREVIEW_CHARS],
        attributes=attributes,
        error_hint=_extract_error_hint(data),
    )


def _extract_error_hint(data: str) -> str | None:
    """Return the payload's ``error`` field when the data is a JSON object.

    DLQ payloads frequently carry the error that caused the
    dead-lettering in an ``error`` field. Returns ``None`` when
    the data is not JSON or has no such field.
    """
    try:
        parsed = json.loads(data)
    except (json.JSONDecodeError, ValueError):
        return None
    if isinstance(parsed, dict) and "error" in parsed:
        return str(parsed["error"])
    return None


@pubsub.mcp.tool(
    annotations=_READONLY_ANNOTATIONS,
    tags=["subscription", "topic"],
    timeout=120,
    task=tasks.TaskConfig(mode="optional"),
)
async def list_subscriptions_for_topic(
    topic: str,
    ctx: Context,
) -> models.ToolErrorBody | list[models.SubscriptionSummary]:
    """List the subscriptions attached to a topic.

    ``topic`` may be a short name (e.g. ``video-received``) or a full resource
    path of the form ``projects/{project}/topics/{id}``. A short name is
    qualified with the project from Application Default Credentials. Each
    subscription is returned with its delivery type, ack deadline, and
    dead-letter policy.
    """
    await ctx.info(f"Listing subscriptions for topic {topic!r}")
    # The Google clients are blocking gRPC; run them off the event loop. The
    # listing is fanned out: one get_subscription per path, with progress
    # reported as each subscription's config is fetched.
    paths = await asyncio.to_thread(_list_topic_subscription_paths, topic)
    if isinstance(paths, models.ToolErrorBody):
        await ctx.warning(f"list_subscriptions_for_topic failed: {paths.message}")
        return paths

    summaries: list[models.SubscriptionSummary] = []
    total = len(paths)
    for index, path in enumerate(paths, start=1):
        summary = await asyncio.to_thread(_get_subscription_summary, path)
        if isinstance(summary, models.ToolErrorBody):
            await ctx.warning(f"list_subscriptions_for_topic failed: {summary.message}")
            return summary
        summaries.append(summary)
        await ctx.report_progress(progress=index, total=total)

    await ctx.info(f"Found {total} subscription(s) on topic {topic!r}")
    return summaries


def _list_topic_subscription_paths(
    topic: str,
) -> list[str] | models.ToolErrorBody:
    """Resolve a topic and return the paths of its attached subscriptions.

    ``list_topic_subscriptions`` yields only subscription paths; each path's
    config is fetched separately by :func:`_get_subscription_summary`.
    """
    topic_path = _resolve.resolve_topic_path(topic)
    if isinstance(topic_path, models.ToolErrorBody):
        return topic_path

    publisher = pubsub_v1.PublisherClient()
    try:
        return list(publisher.list_topic_subscriptions(topic=topic_path))
    except gcp_exceptions.GoogleAPICallError as exc:
        return models.ToolErrorBody(
            code=type(exc).__name__,
            message=str(exc),
            details={"topic": topic_path},
        )


def _get_subscription_summary(
    path: str,
) -> models.SubscriptionSummary | models.ToolErrorBody:
    """Fetch one subscription's config and trim it to a summary."""
    try:
        sub = pubsub_v1.SubscriberClient().get_subscription(subscription=path)
    except gcp_exceptions.GoogleAPICallError as exc:
        return models.ToolErrorBody(
            code=type(exc).__name__,
            message=str(exc),
            details={"subscription": path},
        )
    return _to_subscription_summary(sub)


def _to_subscription_summary(
    sub: pubsub_v1.types.Subscription,
) -> models.SubscriptionSummary:
    delivery_type, _ = _format.delivery_type(sub)
    return models.SubscriptionSummary(
        name=sub.name,
        delivery_type=delivery_type,
        ack_deadline_seconds=sub.ack_deadline_seconds,
        dead_letter_policy=_format.dead_letter_policy(sub),
    )

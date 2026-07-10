"""Pure formatting and classification helpers for subscription data.

These functions take already-fetched values or ``Subscription`` protos and
shape them into the response models; they make no network calls.
"""

from __future__ import annotations

from google.cloud import pubsub_v1

from pubsub import models


def humanize_duration(seconds: float | None) -> str:
    """Render a duration in seconds as a compact human-readable string.

    Returns ``"no data"`` when ``seconds`` is ``None`` (no recent metric
    point). Otherwise the largest unit shown is hours, e.g. ``"2h 5m 3s"``.
    """
    if seconds is None:
        return "no data"

    total = int(seconds)
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)

    parts = []
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if secs or not parts:
        parts.append(f"{secs}s")
    return " ".join(parts)


def delivery_type(
    sub: pubsub_v1.types.Subscription,
) -> tuple[str, str | None]:
    """Classify a subscription's delivery type and return its push endpoint.

    The endpoint is only set for push subscriptions; it is ``None`` for every
    other delivery type.
    """
    if sub.push_config.push_endpoint:
        return "push", sub.push_config.push_endpoint
    if sub.bigquery_config.table:
        return "bigquery", None
    if sub.cloud_storage_config.bucket:
        return "cloud_storage", None
    return "pull", None


def dead_letter_policy(
    sub: pubsub_v1.types.Subscription,
) -> models.DeadLetterPolicy | None:
    """Return the subscription's dead-letter policy, or ``None`` if unset."""
    if not sub.dead_letter_policy.dead_letter_topic:
        return None
    return models.DeadLetterPolicy(
        dead_letter_topic=sub.dead_letter_policy.dead_letter_topic,
        max_delivery_attempts=sub.dead_letter_policy.max_delivery_attempts or None,
    )

"""Resolve subscription/topic short names to full resource paths.

Agent callers (such as the Apex Diagnosis Agent) need not know project IDs: a
bare short name is qualified with the project from Application Default
Credentials, while a value that is already a full path is returned unchanged.
Failures are returned as ``ToolErrorBody`` values, never raised.
"""

from __future__ import annotations

import google.auth
from google.auth import exceptions as auth_exceptions
from google.cloud import pubsub_v1

from pubsub import models


def resolve_subscription_path(
    subscription: str,
) -> str | models.ToolErrorBody:
    """Resolve a subscription short name or full path to a full resource path.

    A value already of the form ``projects/{project}/subscriptions/{id}`` is
    returned unchanged. A bare short name (e.g. ``sub-video-received``) is
    qualified with the project from Application Default Credentials, so callers
    such as the Data Collection Agent need not know project IDs.
    """
    if pubsub_v1.SubscriberClient.parse_subscription_path(subscription):
        return subscription

    try:
        _, project = google.auth.default()
    except auth_exceptions.DefaultCredentialsError as exc:
        return models.ToolErrorBody(
            code=type(exc).__name__,
            message=(
                "subscription was given as a short name but no project "
                "could be resolved from Application Default "
                f"Credentials: {exc}"
            ),
            details={"subscription": subscription},
        )

    if not project:
        return models.ToolErrorBody(
            code="invalid_argument",
            message=(
                "subscription was given as a short name "
                "but Application Default "
                "Credentials supplied no project; pass a full path of the "
                "form projects/{project}/subscriptions/{id}"
            ),
            details={"subscription": subscription},
        )

    return pubsub_v1.SubscriberClient.subscription_path(project, subscription)


def resolve_topic_path(topic: str) -> str | models.ToolErrorBody:
    """Resolve a topic short name or full path to a full resource path.

    A value already of the form ``projects/{project}/topics/{id}`` is returned
    unchanged. A bare short name is qualified with the project from Application
    Default Credentials.
    """
    if pubsub_v1.PublisherClient.parse_topic_path(topic):
        return topic

    try:
        _, project = google.auth.default()
    except auth_exceptions.DefaultCredentialsError as exc:
        return models.ToolErrorBody(
            code=type(exc).__name__,
            message=(
                "topic was given as a short name but no project could be "
                f"resolved from Application Default Credentials: {exc}"
            ),
            details={"topic": topic},
        )

    if not project:
        return models.ToolErrorBody(
            code="invalid_argument",
            message=(
                "topic was given as a short name but Application Default "
                "Credentials supplied no project; pass "
                "a full path of the form "
                "projects/{project}/topics/{id}"
            ),
            details={"topic": topic},
        )

    return pubsub_v1.PublisherClient.topic_path(project, topic)

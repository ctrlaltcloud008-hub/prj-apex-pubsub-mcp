"""Cloud Monitoring helpers for live subscription backlog stats.

Backlog counts are not exposed by the Pub/Sub Admin API, so they are read from
the ``pubsub.googleapis.com/subscription/*`` time series. Metrics lag real time
by a few minutes and may be absent for new or idle subscriptions, so the
readers return ``None``/``[]`` rather than raising.
"""

from __future__ import annotations

import time

from google.cloud import monitoring_v3

# Cloud Monitoring metrics carrying the live backlog stats. These are not
# exposed by the Pub/Sub Admin API and must be read from time series.
_METRIC_PREFIX = "pubsub.googleapis.com/subscription/"

# Window (seconds) to look back for the latest metric point. Pub/Sub backlog
# metrics are sampled roughly once a minute and lag real time by a few minutes.
_METRIC_LOOKBACK_SECONDS = 600

# Backlog is only called GROWING/DRAINING when the change across the window
# exceeds this much; otherwise it reads as STABLE. The relative term absorbs
# sampling jitter on large backlogs; the absolute floor keeps tiny
# backlogs from flickering on a one- or two-message wiggle.
_BACKLOG_TREND_REL = 0.10
_BACKLOG_TREND_MIN_DELTA = 5


def metric_points(
    client: monitoring_v3.MetricServiceClient,
    project: str,
    subscription_id: str,
    metric: str,
) -> list[int]:
    """Return a subscription metric's values over the lookback window.

    Values are returned newest first. The list is empty when the series has no
    point in the window (e.g. a brand-new subscription or one with no traffic).
    """
    now = time.time()
    interval = monitoring_v3.TimeInterval(
        start_time={"seconds": int(now - _METRIC_LOOKBACK_SECONDS)},
        end_time={"seconds": int(now)},
    )
    series = client.list_time_series(
        request=monitoring_v3.ListTimeSeriesRequest(
            name=f"projects/{project}",
            filter=(
                f'metric.type = "{_METRIC_PREFIX}{metric}" '
                f'AND resource.labels.subscription_id = "{subscription_id}"'
            ),
            interval=interval,
            view=monitoring_v3.ListTimeSeriesRequest.TimeSeriesView.FULL,
        )
    )
    for result in series:
        if result.points:
            # Points are returned newest first.
            return [point.value.int64_value for point in result.points]
    return []


def latest_metric(
    client: monitoring_v3.MetricServiceClient,
    project: str,
    subscription_id: str,
    metric: str,
) -> int | None:
    """Return the most recent value of a subscription metric, or ``None``."""
    points = metric_points(client, project, subscription_id, metric)
    return points[0] if points else None


def backlog_trend(points: list[int]) -> str | None:
    """Classify the backlog direction from a newest-first series of counts.

    Returns ``"GROWING"``, ``"DRAINING"``, or ``"STABLE"``, or ``None`` when
    fewer than two points make a direction undefinable. A change is only called
    GROWING/DRAINING when it exceeds a relative threshold,
    so sampling jitter on a flat backlog reads as STABLE.
    """
    if len(points) < 2:
        return None

    newest = points[0]
    oldest = points[-1]
    delta = newest - oldest
    threshold = max(
        _BACKLOG_TREND_MIN_DELTA,
        int(_BACKLOG_TREND_REL * max(points)),
    )

    if delta > threshold:
        return "GROWING"
    if delta < -threshold:
        return "DRAINING"
    return "STABLE"

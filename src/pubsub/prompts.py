"""Reusable diagnosis prompts for the pubsub-mcp server.

Tools expose raw subscription state; a prompt encodes *how* to read that state
to localize a pipeline failure. ``diagnose_pipeline_failure`` turns the
producer / consumer / queue triage methodology into a parameterized template the
Apex Diagnosis Agent can invoke, rather than leaving it implicit.
"""

from __future__ import annotations

import pubsub


@pubsub.mcp.prompt(tags=["subscription", "diagnosis"])
def diagnose_pipeline_failure(subscription: str) -> str:
    """Guide a structured triage of a stalled Pub/Sub pipeline.

    ``subscription`` is the subscription to diagnose, given as a short name
    (e.g. ``sub-video-received``) or a full resource path. The prompt walks the
    available tools in the order that localizes a failure to the producer,
    the consumer, or the queue.
    """
    return f"""\
You are diagnosing a possible failure in the Pub/Sub pipeline feeding the \
subscription `{subscription}`. Your goal is to localize the failure to one of:

- **Producer** — messages are not being published to the topic.
- **Consumer** — messages arrive but are not being processed/acked.
- **Queue** — messages are dead-lettering and accumulating in a DLQ.

Work through these steps, using each tool's output before moving on:

1. Call `get_subscription_stats("{subscription}")`. Read:
   - `stats.backlog_trend` — GROWING is the strongest signal of a consumer that
     has fallen behind or stalled; DRAINING means it is recovering; STABLE with a
     non-zero backlog may still indicate a slow consumer.
   - `stats.num_undelivered_messages` — the current backlog size. `None` means
     Cloud Monitoring has no recent point (a new or idle subscription); a backlog
     that is consistently zero with a healthy topic points away from the consumer.
   - `config.dead_letter_policy` — note the `dead_letter_topic`, since a DLQ
     subscription is where you will peek in step 3.

2. Call `get_oldest_unacked_age("{subscription}")`. If `exceeds_ack_deadline` is
   true, the oldest message has outlived the ack deadline and is expiring and
   being redelivered — a classic sign the **consumer** is failing to ack (crashing,
   too slow, or erroring before ack). A small age with a flat backlog argues the
   consumer is healthy and you should look upstream at the **producer**.

3. If a dead-letter policy exists, call
   `get_dlq_messages("<dead-letter subscription>")` (the DLQ subscription
   attached to the dead-letter topic, often suffixed `-dlq`). This is a
   non-destructive peek — messages stay in the DLQ. For each message inspect
   `error_hint` and `data_preview` for the failure cause, and `delivery_attempt`
   to confirm messages exhausted their retries. A filling DLQ localizes the
   failure to the **queue**: messages are valid but the consumer rejects them.

4. If you need to understand fan-out, call
   `list_subscriptions_for_topic("<topic from config.topic>")` to see every
   subscription on the topic, its delivery type, and dead-letter policy — useful
   when one consumer is broken but others on the same topic are healthy
   (which rules out the producer).

Conclude with: the most likely failure location (producer / consumer / queue),
the specific evidence from the tool outputs that supports it, and the next
action to confirm or remediate.
"""

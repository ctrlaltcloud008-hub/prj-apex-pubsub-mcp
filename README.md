# prj-apex-pubsub-mcp

Read-only MCP server exposing Pub/Sub subscription state to the Apex Diagnosis
Agent. It helps localize a pipeline failure to the **producer** (messages not
being published), the **consumer** (messages not being processed), or the
**queue** (DLQ accumulation).

## Tools

| Tool | Purpose |
| --- | --- |
| `get_subscription_stats` | Subscription config + live backlog stats, including `backlog_trend` (GROWING / DRAINING / STABLE). |
| `get_oldest_unacked_age` | Age of the oldest unacked message, flagged when it exceeds the ack deadline (messages expiring/redelivering). |
| `get_dlq_messages` | Peek up to `limit` messages in a dead-letter subscription **without acking** them (non-destructive). |
| `list_subscriptions_for_topic` | List subscriptions attached to a topic with delivery type, ack deadline, and dead-letter policy. |

## Prompts

| Prompt | Purpose |
| --- | --- |
| `diagnose_pipeline_failure` | A parameterized triage template that walks the four tools in order to localize a stalled pipeline to the producer, consumer, or queue. |

The tools expose raw subscription state; this prompt encodes *how* to read that
state, turning the producer/consumer/queue methodology into a reusable workflow
the agent can invoke directly.

Subscription and topic arguments accept either a short name
(e.g. `sub-video-received`) or a full resource path
(`projects/{project}/subscriptions/{id}`). Short names are qualified with the
project from Application Default Credentials, so callers need not know project
IDs.

### Peek, never consume

`get_dlq_messages` pulls messages and then immediately releases them
(`modify_ack_deadline = 0`) — it **never** calls `acknowledge()`, so messages
stay in the DLQ and the pipeline can still retry them.

## Running

Runs as a streamable-HTTP MCP server on port `8090`:

```bash
uv run pubsub
```

Authenticates via Application Default Credentials (Workload Identity in
deployment). Required roles: `roles/pubsub.viewer`, `roles/pubsub.subscriber`
(DLQ peek), `roles/monitoring.viewer` (backlog metrics). Set `ENV=local` to
disable Cloud Logging when running locally.

## Development

```bash
uv run ruff check src
uv run pytest
```

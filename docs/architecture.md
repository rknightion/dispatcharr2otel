---
kind: explanation
reader: operator
---

# Architecture

## Runtime ownership

Dispatcharr runs multiple web and Celery worker processes. The plugin registers optional hooks locally but starts persistent work only when Dispatcharr elects it leader and grants a service through `context["start_service"]`. The elected generation owns collection, export and checkpoints. See the [telemetry reference](reference/telemetry.md) for the schema emitted by that service.

The ZIP uses Python 3.13, the standard library and APIs already in Dispatcharr. The OTLP/HTTP encoder writes binary protobuf without gRPC or a telemetry SDK dependency. The plugin uses explicit manifest v2 permissions and keeps durable state under `context["data_dir"]`.

## Delivery and handoff

The leader polls metrics on their own cadence. The file log and the `SystemEvent` poller have independent checkpoints. A failed export does not advance its unacknowledged cursor, whereas an HTTP 200 `partial_success` response acknowledges the chunk and advances past it without retrying. The in-process span bridge is bounded and drained separately; a bridge failure does not advance either log cursor. Delivery is at least once across process loss for checkpointed records, not exactly once. In-memory spans, including open sessions, can be lost on restart.

Leadership loss signals the service to stop. The shutdown flush is best effort, with a shared 1.5-second budget and no retries; it cannot acknowledge an event cursor. Dispatcharr v0.34.1 gives its service thread a five-second join window. These are budgets, not hard shutdown guarantees: synchronous DNS, database and Redis operations, filesystem access and an in-flight normal export can run past them. The plugin returns ORM connections to Dispatcharr's connection handling; measure pool behaviour on the host rather than assuming idle connection counts cannot change.

The leader refreshes an expiring Redis flag for optional worker tracing and clears it on handoff where Redis is available. The flag expires if the leader cannot refresh or clear it. No worker waits for a collector HTTP response while handling an application request or task. See [in-process traces](signals.md#traces) for the effect of a flag refresh on capture.

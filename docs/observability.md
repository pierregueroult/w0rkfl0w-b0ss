# Observability

The World emits OpenTelemetry metrics and spans. The names below are this package's own: the Workflow SDK documentation defines no metric or span name for a World.

## Setup

`@opentelemetry/api` is an optional peer dependency (`^1.9.0`). The World loads it once, with a dynamic `import()`, when it is created.

- Package not installed: every instrument is a no-op and the World works unchanged.
- Package installed, no provider registered by your app: the API's own no-op meter and tracer are used, and nothing is exported.
- Package installed and your app registers a meter provider and a tracer provider: metrics and spans are exported through them. This package ships no exporter.

If a provider throws while the instruments are created, the instruments stay no-ops and the World still starts.

Meter and tracer are both named `workflow-world-pgboss`, with the package version as scope version. No instrument adds a SQL query.

## Metrics

| Name                                | Type      | Unit         | Attributes                         | Recorded                                                                                           |
| ----------------------------------- | --------- | ------------ | ---------------------------------- | -------------------------------------------------------------------------------------------------- |
| `workflow_pgboss.messages.sent`     | counter   | `{message}`  | `workflow_pgboss.message.kind`     | once per message that pg-boss accepted. A send dropped by deduplication (live key) is not counted. |
| `workflow_pgboss.deliveries`        | counter   | `{delivery}` | `workflow_pgboss.delivery.outcome` | once per delivery, when it ends                                                                    |
| `workflow_pgboss.delivery.duration` | histogram | `ms`         | `workflow_pgboss.delivery.outcome` | time the handler took, once per delivery                                                           |
| `workflow_pgboss.delivery.lag`      | histogram | `ms`         | `workflow_pgboss.message.kind`     | when a delivery starts: now minus the time the job became available, never below 0                 |
| `workflow_pgboss.recovery.runs`     | counter   | `{run}`      | `workflow_pgboss.recovery.result`  | runs a recovery sweep sent again, or gave up on                                                    |

Attribute values:

| Attribute                          | Values                                                                                                                                                      |
| ---------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `workflow_pgboss.message.kind`     | `orchestrator` (the message drives a run's orchestrator), `step` (has a run id, not an orchestrator message), `health_check` (the SDK's queue health check) |
| `workflow_pgboss.delivery.outcome` | `completed`, `retried`, `refused`, `dead_lettered`                                                                                                          |
| `workflow_pgboss.recovery.result`  | `recovered`, `gave_up`                                                                                                                                      |

### Notes on each value

- `completed`: the handler answered with a success status. A continuation (`timeoutSeconds`) is also `completed`.
- `retried`: the delivery failed (non-2xx answer or error) and pg-boss will retry it.
- `refused`: the app refused the queue key, and the job will be retried.
- `dead_lettered`: the third refusal of the queue key, or the failure of the last allowed retry. The job goes to the dead-letter queue.
- `delivery.lag` is recorded on the first delivery of a job only (retry count 0). A retry waited for its backoff, not for a worker, so it has no lag.
- `delivery.lag` compares two clocks: the sender stored the availability time (`Date.now()` plus the delay) when it sent the message, and the consumer reads `Date.now()` when the delivery starts. It uses the sender's clock, not the database's. Clock skew between a producer and a worker shifts the value; values below 0 are recorded as 0.
- `recovery.runs` with `recovered` adds the number of runs sent in a sweep (nothing when it is 0). `gave_up` adds 1 per run, once per process and run, when the run has at least 2 messages in the dead-letter queue.
- There is no queue-size gauge: it would cost one query per collection. Read queue sizes with pg-boss `getQueueStats`, on the queue names in [architecture.md](architecture.md).

## Span

One span per delivery, named `workflow_pgboss.deliver`, kind `CONSUMER`. The delivery handler runs inside it, so spans your app creates while handling the delivery are its children.

| Attribute                          | Value                                                  |
| ---------------------------------- | ------------------------------------------------------ |
| `messaging.system`                 | `pg-boss`                                              |
| `messaging.destination.name`       | the flow queue name                                    |
| `messaging.message.id`             | the message id (`msg_...`), stable across redeliveries |
| `workflow_pgboss.delivery.count`   | delivery count, starting at 1                          |
| `workflow_pgboss.message.kind`     | same values as the metric attribute                    |
| `workflow.run_id`                  | the run id, only when the message names one            |
| `workflow_pgboss.delivery.outcome` | set when the span ends                                 |

For `retried`, `refused` and `dead_lettered`, the span status is `ERROR` with the error message, and the exception is recorded when an error was thrown. For `completed`, the status stays unset.

Parent: when the message carries a `traceCarrier`, the span is a child of the context extracted from it with the registered propagator. A malformed carrier, or a propagator that throws, leaves the span without that parent and never fails the delivery. Without a carrier, the active context is the parent.

## Tests

`packages/world-pgboss/test/telemetry.test.ts` reads these instruments with a test `MeterProvider` after real deliveries.

import { createRequire } from "node:module";
import type * as OpenTelemetry from "@opentelemetry/api";

/** What a message asks for: its run's orchestrator, a step, or a queue health check. */
export type MessageKind = "orchestrator" | "step" | "health_check";
export type DeliveryOutcome = "completed" | "retried" | "refused" | "dead_lettered";

export interface DeliveryInfo {
  queue: string;
  messageId: string;
  runId?: string;
  deliveryCount: number;
  kind: MessageKind;
  /** When the job became available to workers (epoch ms); none on a retry, whose wait is backoff. */
  availableAt?: number;
  /** The sender's trace context, as the message carries it. */
  traceCarrier?: Record<string, string>;
}

export interface DeliveryTelemetry {
  /** Runs `work` with the delivery's span as the active one. */
  run<T>(work: () => Promise<T>): Promise<T>;
  end(outcome: DeliveryOutcome, error?: unknown): void;
}

export interface Telemetry {
  /** Settles once the API is loaded or known absent; never rejects. */
  readonly ready: Promise<void>;
  /** False until the API is loaded, and for good when it is not installed. */
  readonly enabled: boolean;
  messageSent(kind: MessageKind): void;
  deliveryStarted(info: DeliveryInfo): DeliveryTelemetry;
  runsRecovered(count: number): void;
  runGivenUp(): void;
}

type Instruments = Omit<Telemetry, "ready" | "enabled">;
type Api = typeof OpenTelemetry;

/** This package's version, as the instrumentation scope's version. */
function packageVersion(): string | undefined {
  const manifest: unknown = createRequire(import.meta.url)("../package.json");
  if (typeof manifest !== "object" || manifest === null || !("version" in manifest)) return undefined;
  return typeof manifest.version === "string" ? manifest.version : undefined;
}

const SCOPE = "workflow-world-pgboss";
const SCOPE_VERSION = packageVersion();
const FAILED: ReadonlySet<DeliveryOutcome> = new Set(["retried", "refused", "dead_lettered"]);

const NOOP_DELIVERY: DeliveryTelemetry = { run: (work) => work(), end: () => undefined };

function instrumentsOf(api: Api): Instruments {
  const meter = api.metrics.getMeter(SCOPE, SCOPE_VERSION);
  const tracer = api.trace.getTracer(SCOPE, SCOPE_VERSION);
  const sent = meter.createCounter("workflow_pgboss.messages.sent", {
    description: "Messages sent to the queue by the application",
    unit: "{message}",
  });
  const deliveries = meter.createCounter("workflow_pgboss.deliveries", {
    description: "Deliveries of queue messages to the application, by outcome",
    unit: "{delivery}",
  });
  const duration = meter.createHistogram("workflow_pgboss.delivery.duration", {
    description: "Time the application took to handle a delivery",
    unit: "ms",
  });
  const lag = meter.createHistogram("workflow_pgboss.delivery.lag", {
    description: "Time from a message becoming available to its first delivery starting",
    unit: "ms",
  });
  const recovery = meter.createCounter("workflow_pgboss.recovery.runs", {
    description: "Runs the recovery sweep sent again, or gave up on",
    unit: "{run}",
  });

  function parentOf(carrier: Record<string, string> | undefined): OpenTelemetry.Context {
    const active = api.context.active();
    if (carrier === undefined) return active;
    try {
      return api.propagation.extract(active, carrier);
    } catch {
      return active;
    }
  }

  return {
    messageSent: (kind) => sent.add(1, { "workflow_pgboss.message.kind": kind }),
    deliveryStarted(info) {
      const startedAt = performance.now();
      if (info.availableAt !== undefined) {
        lag.record(Math.max(0, Date.now() - info.availableAt), { "workflow_pgboss.message.kind": info.kind });
      }
      const parent = parentOf(info.traceCarrier);
      const span = tracer.startSpan(
        "workflow_pgboss.deliver",
        {
          kind: api.SpanKind.CONSUMER,
          attributes: {
            "messaging.system": "pg-boss",
            "messaging.destination.name": info.queue,
            "messaging.message.id": info.messageId,
            "workflow_pgboss.delivery.count": info.deliveryCount,
            "workflow_pgboss.message.kind": info.kind,
            ...(info.runId !== undefined && { "workflow.run_id": info.runId }),
          },
        },
        parent,
      );
      const active = api.trace.setSpan(parent, span);
      return {
        run: (work) => api.context.with(active, work),
        end(outcome, error) {
          deliveries.add(1, { "workflow_pgboss.delivery.outcome": outcome });
          duration.record(performance.now() - startedAt, { "workflow_pgboss.delivery.outcome": outcome });
          span.setAttribute("workflow_pgboss.delivery.outcome", outcome);
          if (FAILED.has(outcome)) {
            const message = error instanceof Error ? error.message : outcome;
            span.setStatus({ code: api.SpanStatusCode.ERROR, message });
            if (error instanceof Error) span.recordException(error);
          }
          span.end();
        },
      };
    },
    runsRecovered: (count) => {
      if (count > 0) recovery.add(count, { "workflow_pgboss.recovery.result": "recovered" });
    },
    runGivenUp: () => recovery.add(1, { "workflow_pgboss.recovery.result": "gave_up" }),
  };
}

/**
 * The World's metrics and spans. `@opentelemetry/api` is an optional peer: it is loaded
 * here, once, and every call is a no-op until it is, or for good when it is not installed.
 * Nothing is exported unless the application registers a meter or tracer provider.
 */
export function createTelemetry(load: () => Promise<Api> = () => import("@opentelemetry/api")): Telemetry {
  let instruments: Instruments | undefined;
  // A missing API, or a provider that throws while the instruments are made, leaves them no-ops.
  const ready = load()
    .then((api) => {
      instruments = instrumentsOf(api);
    })
    .catch(() => undefined);
  return {
    ready,
    get enabled() {
      return instruments !== undefined;
    },
    messageSent: (kind) => instruments?.messageSent(kind),
    deliveryStarted: (info) => instruments?.deliveryStarted(info) ?? NOOP_DELIVERY,
    runsRecovered: (count) => instruments?.runsRecovered(count),
    runGivenUp: () => instruments?.runGivenUp(),
  };
}

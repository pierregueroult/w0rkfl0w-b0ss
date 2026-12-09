import {
  type Attributes,
  type Context,
  context,
  metrics,
  propagation,
  type Span,
  type SpanContext,
  type SpanOptions,
  type SpanStatus,
  SpanStatusCode,
  type TextMapPropagator,
  type Tracer,
  type TracerProvider,
  trace,
  TraceFlags,
} from "@opentelemetry/api";
import { MeterProvider, MetricReader } from "@opentelemetry/sdk-metrics";

/** A span as the World left it: its parent, attributes, status and whether it ended. */
export interface RecordedSpan {
  name: string;
  parentSpanId: string | undefined;
  traceId: string;
  attributes: Attributes;
  status: SpanStatus;
  ended: boolean;
}

class ManualReader extends MetricReader {
  protected async onShutdown(): Promise<void> {}
  protected async onForceFlush(): Promise<void> {}
}

function randomHex(bytes: number): string {
  return Array.from({ length: bytes }, () =>
    Math.floor(Math.random() * 256)
      .toString(16)
      .padStart(2, "0"),
  ).join("");
}

function recordingSpan(
  name: string,
  options: SpanOptions | undefined,
  parent: SpanContext | undefined,
): [Span, RecordedSpan] {
  const record: RecordedSpan = {
    name,
    parentSpanId: parent?.spanId,
    traceId: parent?.traceId ?? randomHex(16),
    attributes: { ...options?.attributes },
    status: { code: SpanStatusCode.UNSET },
    ended: false,
  };
  const spanContext: SpanContext = { traceId: record.traceId, spanId: randomHex(8), traceFlags: TraceFlags.SAMPLED };
  const span: Span = {
    spanContext: () => spanContext,
    setAttribute(key, value) {
      if (value !== undefined) record.attributes[key] = value;
      return span;
    },
    setAttributes(attributes) {
      Object.assign(record.attributes, attributes);
      return span;
    },
    addEvent: () => span,
    addLink: () => span,
    addLinks: () => span,
    setStatus(status) {
      record.status = status;
      return span;
    },
    updateName(newName) {
      record.name = newName;
      return span;
    },
    end() {
      record.ended = true;
    },
    isRecording: () => !record.ended,
    recordException: () => undefined,
  };
  return [span, record];
}

/** W3C `traceparent` only: enough to check that a message's carrier parents the delivery span. */
const traceparentPropagator: TextMapPropagator = {
  inject: () => undefined,
  extract(ctx, carrier) {
    const carried: unknown = carrier;
    const value =
      typeof carried === "object" &&
      carried !== null &&
      "traceparent" in carried &&
      typeof carried.traceparent === "string"
        ? carried.traceparent
        : undefined;
    if (value === "throw") throw new Error("a propagator that fails on this carrier");
    const match = value?.match(/^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$/);
    if (!match) return ctx;
    return trace.setSpanContext(ctx, {
      traceId: match[1],
      spanId: match[2],
      traceFlags: Number.parseInt(match[3], 16),
      isRemote: true,
    });
  },
  fields: () => ["traceparent"],
};

export interface TestTelemetry {
  spans: RecordedSpan[];
  /** Sum of a counter's points whose attributes include `attributes`. */
  counter(name: string, attributes?: Attributes): Promise<number>;
  /** Number of values a histogram recorded, over its points whose attributes include `attributes`. */
  histogramCount(name: string, attributes?: Attributes): Promise<number>;
}

/** The number of values a histogram point recorded. */
function histogramCountOf(value: unknown): number {
  if (typeof value !== "object" || value === null || !("count" in value)) return Number.NaN;
  return typeof value.count === "number" ? value.count : Number.NaN;
}

const matches = (point: Attributes, wanted: Attributes): boolean =>
  Object.entries(wanted).every(([key, value]) => point[key] === value);

/** Registers global meter, tracer and propagator for the test file; call once, before any World. */
export function installTestTelemetry(): TestTelemetry {
  const reader = new ManualReader();
  metrics.setGlobalMeterProvider(new MeterProvider({ readers: [reader] }));
  const spans: RecordedSpan[] = [];
  // A recording tracer with startSpan only, the one method the World calls.
  // oxlint-disable-next-line typescript/no-unsafe-type-assertion -- see above
  const tracer = {
    startSpan(name: string, options?: SpanOptions, ctx?: Context): Span {
      const [span, record] = recordingSpan(name, options, trace.getSpanContext(ctx ?? context.active()));
      spans.push(record);
      return span;
    },
  } as unknown as Tracer;
  const provider: TracerProvider = { getTracer: () => tracer };
  trace.setGlobalTracerProvider(provider);
  propagation.setGlobalPropagator(traceparentPropagator);

  async function points(name: string): Promise<{ attributes: Attributes; value: unknown }[]> {
    const { resourceMetrics } = await reader.collect();
    return resourceMetrics.scopeMetrics
      .flatMap((scope) => scope.metrics)
      .filter((metric) => metric.descriptor.name === name)
      .flatMap((metric) => metric.dataPoints as { attributes: Attributes; value: unknown }[]);
  }

  return {
    spans,
    async counter(name, attributes = {}) {
      return (await points(name))
        .filter((p) => matches(p.attributes, attributes))
        .reduce((sum, p) => sum + (typeof p.value === "number" ? p.value : Number.NaN), 0);
    },
    async histogramCount(name, attributes = {}) {
      return (await points(name))
        .filter((p) => matches(p.attributes, attributes))
        .reduce((sum, p) => sum + histogramCountOf(p.value), 0);
    },
  };
}

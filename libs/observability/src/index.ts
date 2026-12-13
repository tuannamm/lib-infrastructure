import { Observable } from 'rxjs';
import { context, metrics, trace, SpanStatusCode, type Attributes, type Context, type Meter, ROOT_CONTEXT, SpanKind, type SpanOptions } from '@opentelemetry/api';
import { W3CTraceContextPropagator } from '@opentelemetry/core';
import { JsonLogger } from './logger';
export { JsonLogger } from './logger';

export function meter(name: string): Meter { return metrics.getMeter(name); }

export function instruments(name = 'project-management') {
  const m = meter(name);
  const seconds = { unit: 's', advice: { explicitBucketBoundaries: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60] } };
  return {
    rpcClientDuration: m.createHistogram('pm_rpc_client_duration_seconds', seconds),
    rpcServerDuration: m.createHistogram('pm_rpc_server_duration_seconds', seconds),
    outboxPublishLag: m.createHistogram('pm_outbox_publish_lag_seconds', seconds),
    outboxPending: m.createObservableGauge('pm_outbox_pending'),
    consumerMessages: m.createCounter('pm_consumer_messages_total'),
    authzCacheRequests: m.createCounter('pm_authz_cache_requests_total'),
    dlqMessages: m.createGauge('pm_dlq_messages'),
    indexConfigs: m.createGauge('pm_index_configs'),
  };
}

const propagator = new W3CTraceContextPropagator();
export function injectTraceContext(carrier: Record<string, string>, ctx: Context = context.active()): void {
  propagator.inject(ctx, carrier, { set: (target, key, value) => { target[key] = value; } });
}
export function extractTraceContext(carrier: Record<string, string>, ctx: Context = context.active()): Context {
  return propagator.extract(ctx, carrier, { keys: Object.keys, get: (target, key) => target[key] });
}
export function withSpan<T>(name: string, fn: () => T, attrs?: Attributes, options?: SpanOptions): T {
  return trace.getTracer('project-management').startActiveSpan(name, { attributes: attrs, ...options }, span => {
    try {
      const result = fn();
      if (result && typeof (result as unknown as PromiseLike<unknown>).then === 'function') {
        return Promise.resolve(result).catch(error => { span.recordException(error as Error); span.setStatus({ code: SpanStatusCode.ERROR }); throw error; }).finally(() => span.end()) as T;
      }
      span.end();
      return result;
    } catch (error) {
      span.recordException(error as Error); span.setStatus({ code: SpanStatusCode.ERROR }); span.end(); throw error;
    }
  });
}

/** Transport metadata is separate from business DTO properties. */
export const RPC_TRACE_FIELD = '__rpcTrace';
export function traceCarrier(value: unknown): Record<string, string> {
  const carrier: Record<string, string> = {};
  if (value && typeof value === 'object') {
    for (const key of ['traceparent', 'tracestate']) {
      const field = (value as Record<string, unknown>)[key];
      if (typeof field === 'string' && field.length <= 512) carrier[key] = field;
    }
  }
  return carrier;
}
export function currentTraceContext(): Record<string, string> {
  const carrier: Record<string, string> = {};
  injectTraceContext(carrier);
  return carrier;
}
export function rpcPayload(data: unknown): unknown {
  if (!data || typeof data !== 'object' || Array.isArray(data)) return data;
  const carrier = currentTraceContext();
  const payload = { ...data } as Record<string, unknown>;
  delete payload[RPC_TRACE_FIELD];
  return Object.keys(carrier).length ? { ...payload, [RPC_TRACE_FIELD]: carrier } : payload;
}
export function rpcOutcome(error: unknown): 'error' | 'timeout' {
  const value = error as { name?: string; code?: string } | undefined;
  return /timeout/i.test(value?.name ?? '') || /TIMEOUT/.test(value?.code ?? '') ? 'timeout' : 'error';
}
export async function rpcClientCall<T>(pattern: string, call: () => Promise<T>): Promise<T> {
  return withSpan(`rpc.client ${pattern}`, async () => {
    const started = performance.now();
    let outcome = 'ok';
    try { return await call(); }
    catch (error) { outcome = rpcOutcome(error); throw error; }
    finally {
      const durationMs = performance.now() - started;
      instruments().rpcClientDuration.record(durationMs / 1000, { pattern, outcome });
      if (outcome !== 'ok' && process.env.LOG_ACCESS !== 'false')
        new JsonLogger('Access').log('rpc.client', { pattern, outcome, durationMs });
    }
  }, undefined, { kind: SpanKind.CLIENT });
}
/** Subscribe inside the span context; end on completion, error or cancellation. */
export function transportObservable<T>(
  name: string,
  carrier: unknown,
  call: () => Observable<T>,
  options: SpanOptions = {},
  onEnd?: (error?: unknown) => void,
): Observable<T> {
  return new Observable(subscriber => {
    const parent = extractTraceContext(traceCarrier(carrier), ROOT_CONTEXT);
    const linked = trace.getSpanContext(parent);
    const span = trace.getTracer('project-management').startSpan(name, {
      kind: name.startsWith('consume ') ? SpanKind.CONSUMER : SpanKind.SERVER,
      ...options,
      ...(linked && name.startsWith('consume ') ? { links: [{ context: linked }] } : {}),
    }, parent);
    let failure: unknown;
    const subscription = context.with(trace.setSpan(parent, span), () => {
      try {
        return call().subscribe({
          next: value => subscriber.next(value),
          error: error => {
            failure = error;
            span.recordException(error instanceof Error ? error : new Error(String(error)));
            span.setStatus({ code: SpanStatusCode.ERROR });
            subscriber.error(error);
          },
          complete: () => subscriber.complete(),
        });
      } catch (error) {
        failure = error;
        span.recordException(error instanceof Error ? error : new Error(String(error)));
        span.setStatus({ code: SpanStatusCode.ERROR });
        subscriber.error(error);
        return undefined;
      }
    });
    return () => {
      subscription?.unsubscribe();
      try { context.with(trace.setSpan(parent, span), () => onEnd?.(failure)); }
      finally { span.end(); }
    };
  });
}

/** Restore persisted producer context before instrumented AMQP publishing. */
export function withProducerContext<T>(carrier: unknown, call: () => T, name = 'outbox.publish'): T {
  const parent = extractTraceContext(traceCarrier(carrier), ROOT_CONTEXT);
  const linked = trace.getSpanContext(parent);
  return context.with(parent, () => withSpan(name, call, undefined, {
    ...(linked ? { links: [{ context: linked }] } : {}),
  }));
}

import { context, trace, TraceFlags, logs, ROOT_CONTEXT } from '@opentelemetry/api';
import { RequestContext } from '@lib-infrastructure/core';
import { JsonLogger, extractTraceContext, injectTraceContext, instruments, meter } from './index';

afterEach(() => { delete process.env.LOG_LEVEL; delete process.env.LOG_FORMAT; delete process.env.OTEL_EXPORTER_OTLP_ENDPOINT; });
test('logger includes context and redacts nested secrets', () => {
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => true);
  const span = trace.wrapSpanContext({ traceId: '12345678901234567890123456789012', spanId: '1234567890123456', traceFlags: TraceFlags.SAMPLED });
  jest.spyOn(trace, 'getActiveSpan').mockReturnValue(span);
  context.with(trace.setSpan(context.active(), span), () => RequestContext.run({ requestId: 'request-1' }, () => new JsonLogger('Test').log('hello', { password: 'bad', nested: { token: 'bad' } })));
  const record = JSON.parse(output.mock.calls[0][0] as string);
  expect(record).toMatchObject({ level: 'info', context: 'Test', msg: 'hello', requestId: 'request-1', traceId: '12345678901234567890123456789012', spanId: '1234567890123456', password: '[REDACTED]', nested: { token: '[REDACTED]' } });
});
test('logger respects level and includes error stack', () => {
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => true);
  process.env.LOG_LEVEL = 'warn';
  const logger = new JsonLogger(); logger.log('hidden'); logger.error('failed', 'stack', 'Context');
  expect(output).toHaveBeenCalledTimes(1);
  expect(JSON.parse(output.mock.calls[0][0] as string)).toMatchObject({ level: 'error', err: 'stack', context: 'Context' });
});
test('trace context survives inject and extract', () => {
  const spanContext = { traceId: '12345678901234567890123456789012', spanId: '1234567890123456', traceFlags: TraceFlags.SAMPLED };
  const carrier: Record<string, string> = {};
  injectTraceContext(carrier, trace.setSpanContext(context.active(), spanContext));
  expect(trace.getSpanContext(extractTraceContext(carrier))?.traceId).toBe(spanContext.traceId);
  expect(carrier.traceparent).toContain(spanContext.spanId);
});
test('metric helpers use the fixed names', () => {
  const m = meter('test');
  const names: string[] = [];
  for (const method of ['createHistogram', 'createGauge', 'createCounter', 'createObservableGauge'] as const) jest.spyOn(m, method).mockImplementation(((name: string) => { names.push(name); return {} as never; }) as never);
  jest.spyOn(require('@opentelemetry/api').metrics, 'getMeter').mockReturnValue(m);
  instruments('test');
  expect(names).toEqual(['pm_rpc_client_duration_seconds', 'pm_rpc_server_duration_seconds', 'pm_outbox_publish_lag_seconds', 'pm_outbox_pending', 'pm_consumer_messages_total', 'pm_authz_cache_requests_total', 'pm_dlq_messages', 'pm_index_configs']);
});
test('register does not start SDK without endpoint', () => {
  const sdk = jest.spyOn(require('@opentelemetry/sdk-node'), 'NodeSDK');
  delete process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
  jest.isolateModules(() => require('./register'));
  expect(sdk).not.toHaveBeenCalled();
});

test('OTLP body matches stdout JSON and carries native trace context without record attributes', () => {
  process.env.OTEL_EXPORTER_OTLP_ENDPOINT = 'http://collector';
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => true);
  const emit = jest.fn();
  jest.spyOn(logs, 'getLogger').mockReturnValue({ emit } as never);
  const active = trace.setSpanContext(ROOT_CONTEXT, { traceId: '12345678901234567890123456789012', spanId: '1234567890123456', traceFlags: TraceFlags.SAMPLED });
  jest.spyOn(context, 'active').mockReturnValue(active);
  new JsonLogger('Test').log('structured', { password: 'hidden' });
  const emitted = emit.mock.calls[0][0];
  expect(emitted.body + '\n').toBe(output.mock.calls[0][0]);
  expect(JSON.parse(emitted.body)).toMatchObject({ msg: 'structured', password: '[REDACTED]' });
  expect(trace.getSpanContext(emitted.context)).toMatchObject({ traceId: '12345678901234567890123456789012', spanId: '1234567890123456' });
  expect(emitted.attributes).toBeUndefined();
});

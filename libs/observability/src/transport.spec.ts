import { Logger, ConsoleLogger } from '@nestjs/common';
import { RequestContext } from '@lib-infrastructure/core';
import { ServiceRpcClient } from '@org/service-discovery-client';
import { context, trace, ROOT_CONTEXT, TraceFlags, metrics } from '@opentelemetry/api';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { TracerProvider, SimpleSpanProcessor, InMemorySpanExporter } from '@opentelemetry/sdk-trace';
import { lastValueFrom, Observable, of, throwError, NEVER } from 'rxjs';
import { JsonLogger, rpcPayload, rpcClientCall, transportObservable, traceCarrier } from './index';

const exporter = new InMemorySpanExporter();
const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
beforeAll(() => {
  trace.setGlobalTracerProvider(provider);
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
});
afterAll(async () => { await provider.shutdown(); trace.disable(); context.disable(); });
afterEach(() => { exporter.reset(); delete process.env.LOG_ACCESS; });
const parent = { traceId: '12345678901234567890123456789012', spanId: '1234567890123456', traceFlags: TraceFlags.SAMPLED };
const carrier = { traceparent: `00-${parent.traceId}-${parent.spanId}-01`, tracestate: 'vendor=value' };

test('RPC metadata replaces caller metadata without mutating the payload and preserves primitive compatibility', () => {
  const payload = { label: 'business', __rpcTrace: { traceparent: 'untrusted' } };
  const result = context.with(trace.setSpanContext(ROOT_CONTEXT, parent), () => rpcPayload(payload));
  expect(result).toMatchObject({ label: 'business', __rpcTrace: { traceparent: carrier.traceparent } });
  expect(payload.__rpcTrace.traceparent).toBe('untrusted');
  expect(rpcPayload('legacy')).toBe('legacy');
  expect(rpcPayload([1])).toEqual([1]);
  expect(traceCarrier({ traceparent: 42, tracestate: 'x'.repeat(513), other: 'bad' })).toEqual({});
});

test('consumer context is parent and link, including asynchronous work', async () => {
  const seen = await lastValueFrom(transportObservable('consume task.created', carrier, () => new Observable(subscriber => {
    setImmediate(() => { subscriber.next(trace.getActiveSpan()?.spanContext()); subscriber.complete(); });
  })));
  expect(seen).toMatchObject({ traceId: parent.traceId });
  const span = exporter.getFinishedSpans()[0];
  expect(span.parentSpanContext?.spanId).toBe(parent.spanId);
  expect(span.links[0].context.traceId).toBe(parent.traceId);
});

test('missing or invalid context creates a root even inside an unrelated active span; errors end spans', async () => {
  await context.with(trace.setSpanContext(ROOT_CONTEXT, parent), async () => {
    await expect(lastValueFrom(transportObservable('consume legacy', {}, () => throwError(() => new Error('failure'))))).rejects.toThrow('failure');
  });
  const span = exporter.getFinishedSpans()[0];
  expect(span.parentSpanContext).toBeUndefined();
  expect(span.spanContext().traceId).not.toBe(parent.traceId);
  expect(span.status.code).toBe(2);
});

test('cancellation ends the span once', () => {
  let ended = 0;
  const subscription = transportObservable('rpc.server cancelled', {}, () => new Observable(), {}, () => { ended++; }).subscribe();
  subscription.unsubscribe(); subscription.unsubscribe();
  expect(ended).toBe(1);
  expect(exporter.getFinishedSpans()).toHaveLength(1);
});

test.each(['ok', 'error', 'timeout'])('RPC duration records pattern and %s outcome', async outcome => {
  const record = jest.fn();
  const real = metrics.getMeter('test');
  jest.spyOn(real, 'createHistogram').mockReturnValue({ record } as never);
  jest.spyOn(metrics, 'getMeter').mockReturnValue(real);
  const call = rpcClientCall('fixture.call', async () => {
    if (outcome !== 'ok') throw Object.assign(new Error('failed'), { name: outcome === 'timeout' ? 'TimeoutError' : 'Error' });
    return 'ok';
  });
  if (outcome === 'ok') await expect(call).resolves.toBe('ok');
  else await expect(call).rejects.toThrow('failed');
  expect(record).toHaveBeenCalledWith(expect.any(Number), { pattern: 'fixture.call', outcome });
});

test.each(['gateway', 'discovery'])('%s RPC client logs only failures while its span and request context are active', async adapter => {
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => { expect(trace.getActiveSpan()?.isRecording()).toBe(true); return true; });
  Logger.overrideLogger(new JsonLogger());
  try {
    for (const outcome of ['ok', 'error', 'timeout']) {
      output.mockClear(); exporter.reset();
      let spanId: string | undefined;
      const call = async () => {
        spanId = trace.getActiveSpan()?.spanContext().spanId;
        if (outcome !== 'ok') throw Object.assign(new Error('payload-secret'), { name: outcome === 'timeout' ? 'TimeoutError' : 'Error' });
        return 'done';
      };
      const client = new ServiceRpcClient({ registryUrl: 'http://fixture', rpcTimeoutMs: 5 }, {
        fetch: async () => new Response(JSON.stringify({ instances: [{ id: 'one', service: 'fixture', host: 'localhost', port: 1, patterns: ['fixture.call'] }] })),
        createClient: () => ({ close: () => undefined, send: () => {
          spanId = trace.getActiveSpan()?.spanContext().spanId;
          return outcome === 'ok' ? of('done') : outcome === 'timeout' ? NEVER : throwError(() => new Error('payload-secret'));
        } }) as never,
      });
      try {
        const pending = RequestContext.run({ requestId: 'req-client' }, () => adapter === 'gateway' ? rpcClientCall('fixture.call', call) : client.send('fixture', 'fixture.call', { secret: 'payload-secret' }));
        if (outcome === 'ok') { await pending; expect(output).not.toHaveBeenCalled(); }
        else {
          await expect(pending).rejects.toThrow();
          expect(output).toHaveBeenCalledTimes(1);
          const span = exporter.getFinishedSpans().find(span => span.name === 'rpc.client fixture.call')!;
          const line = JSON.parse(String(output.mock.calls[0][0]));
          expect(line).toMatchObject({ level: 'info', msg: 'rpc.client', pattern: 'fixture.call', outcome,
            durationMs: expect.any(Number), traceId: span.spanContext().traceId, spanId, requestId: 'req-client' });
          expect(line.durationMs).toBeGreaterThanOrEqual(0);
          expect(JSON.stringify(line)).not.toContain('payload-secret');
        }
      } finally { client.close(); }
    }
  } finally { Logger.overrideLogger(new ConsoleLogger()); }
});

test.each(['gateway', 'discovery'])('LOG_ACCESS=false suppresses %s RPC client access logs', async adapter => {
  process.env.LOG_ACCESS = 'false';
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => true);
  Logger.overrideLogger(new JsonLogger());
  const client = new ServiceRpcClient({ registryUrl: 'http://fixture' }, { fetch: async () => new Response(JSON.stringify({ instances: [] })) });
  try {
    const pending = adapter === 'gateway' ? rpcClientCall('fixture.call', async () => { throw new Error('failed'); }) : client.send('fixture', 'fixture.call', {});
    await expect(pending).rejects.toThrow();
    expect(output).not.toHaveBeenCalled();
  } finally { client.close(); Logger.overrideLogger(new ConsoleLogger()); }
});

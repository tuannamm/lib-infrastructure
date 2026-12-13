import 'reflect-metadata';
import { metrics, trace, context } from '@opentelemetry/api';
import { TracerProvider, SimpleSpanProcessor, InMemorySpanExporter } from '@opentelemetry/sdk-trace';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { RmqContext } from '@nestjs/microservices';
import { lastValueFrom, of, throwError } from 'rxjs';
import { RabbitMQServer } from '../src/lib/server';
import { RabbitMQService, resolveRabbitMQOptions, markDuplicateDelivery } from '../src';

const carrier = { traceparent: '00-12345678901234567890123456789012-1234567890123456-01', tracestate: 'vendor=value' };
const config = () => resolveRabbitMQOptions({ uri: 'amqp://localhost', queue: 'trace.queue', exchange: 'trace.events', retryDelaysMs: [100] });
const exporter = new InMemorySpanExporter();
const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
beforeAll(() => { trace.setGlobalTracerProvider(provider); context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable()); });
afterAll(async () => { await provider.shutdown(); trace.disable(); context.disable(); });
afterEach(() => { exporter.reset(); delete process.env.LOG_ACCESS; });

test('event and command publish use the persisted W3C headers', async () => {
  const service = new RabbitMQService(config());
  const publish = jest.fn(async () => undefined);
  (service as any).eventPublisher.publish = publish;
  (service as any).eventPublisher.ensureTopicExchange = async () => undefined;
  const base = { id: '12345678-1234-4234-8234-123456789012', version: 1, source: 'source', occurredAt: new Date().toISOString(), correlationId: 'correlation', actor: { type: 'system', id: 'source' }, data: {} };
  await service.publishEvent({ ...base, type: 'task', action: 'created' } as never, { traceContext: carrier });
  await service.publishCommand({ ...base, pattern: 'task.create', target: 'target' } as never, { traceContext: carrier });
  expect(publish.mock.calls).toHaveLength(2);
  for (const args of publish.mock.calls as any[]) expect(args[3].headers).toMatchObject(carrier);
  await service.onApplicationShutdown();
});

test.each(['ack', 'retry', 'dlq', 'duplicate'])('consumer records %s once and keeps producer headers', async outcome => {
  const add = jest.fn();
  const m = metrics.getMeter('test');
  jest.spyOn(m, 'createCounter').mockReturnValue({ add } as never);
  jest.spyOn(metrics, 'getMeter').mockReturnValue(m);
  const publish = jest.fn(async () => undefined);
  const server = new RabbitMQServer(config(), { publish, close: async () => undefined } as never);
  const channel = { ack: jest.fn(), nack: jest.fn(), close: async () => undefined };
  const message = { properties: { headers: { ...carrier } }, fields: { exchange: 'trace.events', routingKey: 'task.created' }, content: Buffer.from('{}') };
  const ctx = new RmqContext([message, channel, 'task.created']);
  (server as any).events.set(message, { count: outcome === 'dlq' ? 1 : 0, key: 'task.created' });
  if (outcome === 'duplicate') markDuplicateDelivery(message);
  await (server as any).settle(ctx, outcome === 'ack' || outcome === 'duplicate', false, new Error('failure'));
  await (server as any).settle(ctx, true);
  expect(add.mock.calls.filter(call => call[1]?.queue === 'trace.queue')).toHaveLength(1);
  expect(add).toHaveBeenCalledWith(1, { service: process.env.OTEL_SERVICE_NAME || process.env.SERVICE_NAME || 'unknown', queue: 'trace.queue', outcome });
  if (outcome === 'retry' || outcome === 'dlq') expect((publish.mock.calls[0] as any[])[3].headers).toMatchObject(carrier);
});

test('handler consumes with the producer parent and link', async () => {
  const server = new RabbitMQServer(config(), { close: async () => undefined } as never);
  const message = { properties: { headers: carrier } };
  const ctx = new RmqContext([message, { ack: () => undefined }, 'task.created']);
  server.addHandler('task.created', async () => of(trace.getActiveSpan()?.spanContext().traceId), true);
  expect(await lastValueFrom(await server.getHandlerByPattern('task.created')!({}, ctx))).toBe('12345678901234567890123456789012');
  const span = exporter.getFinishedSpans()[0];
  expect(span.name).toBe('consume task.created');
  expect(span.parentSpanContext?.spanId).toBe('1234567890123456');
  expect(span.links[0].context.spanId).toBe('1234567890123456');
});

test.each(['ack', 'retry', 'dlq', 'duplicate'])('logs one %s consumer access line inside its span without payloads', async outcome => {
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => { expect(trace.getActiveSpan()?.isRecording()).toBe(true); return true; });
  const server = new RabbitMQServer(config(), { publish: async () => undefined, close: async () => undefined } as never);
  const message = { properties: { headers: carrier }, fields: { exchange: 'trace.events', routingKey: 'task.created' }, content: Buffer.from('do-not-log') };
  const ctx = new RmqContext([message, { ack: () => undefined, close: async () => undefined }, 'task.created']);
  (server as any).events.set(message, { count: outcome === 'dlq' ? 1 : 0, key: 'task.created' });
  if (outcome === 'duplicate') markDuplicateDelivery(message);
  let spanId: string | undefined;
  server.addHandler('task.created', async () => {
    await new Promise(resolve => setImmediate(resolve));
    spanId = trace.getActiveSpan()?.spanContext().spanId;
    return outcome === 'ack' || outcome === 'duplicate' ? of('done') : throwError(() => new Error('do-not-log'));
  }, true);
  const pending = lastValueFrom(await server.getHandlerByPattern('task.created')!({ correlationId: 'req-consumer', secret: 'do-not-log' }, ctx));
  if (outcome === 'ack' || outcome === 'duplicate') await pending;
  else await expect(pending).rejects.toThrow('do-not-log');
  expect(output).toHaveBeenCalledTimes(1);
  const line = JSON.parse(String(output.mock.calls[0][0]));
  expect(line).toMatchObject({ level: 'info', msg: 'consume', routingKey: 'task.created', queue: 'trace.queue', outcome,
    durationMs: expect.any(Number), traceId: '12345678901234567890123456789012', spanId, requestId: 'req-consumer' });
  expect(line.durationMs).toBeGreaterThanOrEqual(0);
  expect(JSON.stringify(line)).not.toContain('do-not-log');
});

test('LOG_ACCESS=false suppresses consumer access logs', async () => {
  process.env.LOG_ACCESS = 'false';
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => true);
  const server = new RabbitMQServer(config());
  const ctx = new RmqContext([{ properties: { headers: carrier } }, { ack: () => undefined }, 'task.created']);
  server.addHandler('task.created', async () => of('done'), true);
  await lastValueFrom(await server.getHandlerByPattern('task.created')!({ correlationId: 'request' }, ctx));
  expect(output).not.toHaveBeenCalled();
});

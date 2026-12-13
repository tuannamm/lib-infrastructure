import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus } from '@nestjs/cqrs';
import type { RmqContext } from '@nestjs/microservices';
import { IsString } from 'class-validator';
import type { Connection } from 'mongoose';
import { context, trace, ROOT_CONTEXT } from '@opentelemetry/api';
import { TracerProvider, InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { DatabaseModule, UnitOfWork, getDatabaseConnectionToken } from '@lib-infrastructure/database';
import { acquireTestInfra } from '@lib-infrastructure/jest-preset/test-infra';
import { RabbitMQModule, RabbitMQService, resolveRabbitMQOptions } from '@lib-infrastructure/rabbitmq';
import { withSpan } from '@lib-infrastructure/observability';
import { BaseEvent, EventPublishModule, IntegrationEvent, OUTBOX_COLLECTION, OutboxRelayService, resetDecoratedIntegrationEvents, type OutboxRecord } from '../src';
import { OUTBOX_TEST_INDEXES } from './index-specs';

class Data { @IsString() label!: string; }

test('one trace crosses the transactional Mongo outbox, confirmed RabbitMQ relay and real consumer', async () => {
  const infra = await acquireTestInfra({ project: 'lib-events', suite: 'trace-continuity', services: ['mongo', 'rabbitmq'] });
  const previousService = process.env.SERVICE_NAME;
  const source = `trace-${randomUUID().slice(0, 8)}`;
  const exchange = `trace.events.${source}`;
  const queue = `trace.consumer.${source}`;
  const exporter = new InMemorySpanExporter();
  const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
  trace.setGlobalTracerProvider(provider);
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  process.env.SERVICE_NAME = source;
  resetDecoratedIntegrationEvents();
  let app: Awaited<ReturnType<typeof NestFactory.create>> | undefined;
  const consumer = new RabbitMQService(resolveRabbitMQOptions({ uri: infra.rabbitmq!.uri, queue, exchange })).server;
  let deadline: ReturnType<typeof setTimeout> | undefined;
  let seen!: { traceId: string; headers: Record<string, string>; id: string };
  let complete!: () => void;
  const received = new Promise<void>(resolve => { complete = resolve; });
  consumer.addHandler('task.created', async (envelope: { id: string }, ctx: RmqContext) => {
    seen = { id: envelope.id, traceId: trace.getActiveSpan()!.spanContext().traceId, headers: ctx.getMessage().properties.headers };
    complete();
  }, true);
  try {
    @IntegrationEvent({ type: 'task', action: 'created', version: 1, data: Data })
    class Created extends BaseEvent<Data> {}
    @Module({
      imports: [CqrsModule.forRoot(), DatabaseModule.forRoot({ uri: infra.mongo!.uri }),
        RabbitMQModule.forRoot({ uri: infra.rabbitmq!.uri, queue: `${source}.producer`, exchange }),
        EventPublishModule.forRoot({ exchange, relay: { intervalMs: 60000 } }), EventPublishModule.forFeature([Created])],
    }) class App {}
    app = await NestFactory.create(App, { logger: false, abortOnError: false });
    await app.init();
    const conn = app.get<Connection>(getDatabaseConnectionToken());
    const outbox = conn.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);
    for (const index of OUTBOX_TEST_INDEXES) await outbox.createIndex(index.keys, index.options);
    await new Promise<void>((resolve, reject) => { void consumer.listen(error => error ? reject(error) : resolve()); });
    const event = new Created({ label: 'traced' });
    await withSpan('producer', () => app!.get(UnitOfWork).run(async () => { app!.get(EventBus).publish(event); }));
    const producer = exporter.getFinishedSpans().find(s => s.name === 'producer')!;
    const row = await outbox.findOne({ _id: event.id });
    expect(row?.traceContext?.traceparent).toContain(producer.spanContext().traceId);
    expect(row?.envelope).not.toHaveProperty('traceContext');
    expect(await context.with(ROOT_CONTEXT, () => app!.get(OutboxRelayService).processBatch())).toBe(1);
    await Promise.race([received, new Promise<never>((_, reject) => { deadline = setTimeout(() => reject(new Error('Consumer deadline')), 15000); })]);
    // The transport settles the delivery and ends its span after the handler returns.
    for (let i = 0; i < 100 && !exporter.getFinishedSpans().some(s => s.name === 'consume task.created'); i++) await new Promise(resolve => setTimeout(resolve, 10));
    const consumed = exporter.getFinishedSpans().find(s => s.name === 'consume task.created')!;
    expect(seen.id).toBe(event.id);
    expect(seen.headers.traceparent).toBe(row!.traceContext!.traceparent);
    expect(seen.traceId).toBe(producer.spanContext().traceId);
    expect(consumed.spanContext().traceId).toBe(producer.spanContext().traceId);
    expect(consumed.parentSpanContext?.spanId).toBe(producer.spanContext().spanId);
    expect(consumed.links[0].context.spanId).toBe(producer.spanContext().spanId);
    expect((await outbox.findOne({ _id: event.id }))?.status).toBe('published');
  } finally {
    clearTimeout(deadline);
    await consumer.close();
    await app?.close();
    await provider.shutdown(); trace.disable(); context.disable();
    if (previousService === undefined) delete process.env.SERVICE_NAME;
    else process.env.SERVICE_NAME = previousService;
    resetDecoratedIntegrationEvents();
    await infra.cleanup();
  }
}, 120000);

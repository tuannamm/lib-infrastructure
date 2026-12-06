import 'reflect-metadata';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import {
  CqrsModule,
  EventBus,
  EventsHandler,
  type IEventHandler,
} from '@nestjs/cqrs';
import * as amqp from 'amqplib';
import { IsNotEmpty, IsString } from 'class-validator';
import { Types, type Connection } from 'mongoose';
import { RequestContext } from '@lib-infrastructure/core';
import {
  DatabaseModule,
  UnitOfWork,
  getDatabaseConnectionToken,
} from '@lib-infrastructure/database';
import {
  startMongoReplicaSet,
  withDatabaseName,
  type MongoReplicaSetHandle,
} from '@lib-infrastructure/database/testing';
import { RabbitMQModule, RabbitMQService } from '@lib-infrastructure/rabbitmq';
import {
  BaseEvent,
  EventOutsideTransactionError,
  EventPublishModule,
  IntegrationEvent,
  OUTBOX_COLLECTION,
  OUTBOX_TTL_SECONDS,
  OutboxRelayService,
  resetDecoratedIntegrationEvents,
  type OutboxRecord,
} from '../src';

class TaskCompletedData {
  @IsString()
  @IsNotEmpty()
  taskId!: string;

  @IsString()
  @IsNotEmpty()
  projectId!: string;
}

class LocalPingEvent {
  constructor(readonly value: string) {}
}

const docker = (...args: string[]) =>
  execFileSync('docker', args, {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 60_000,
  }).trim();

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function until<T>(
  fn: () => Promise<T | false | null | undefined> | T | false | null | undefined,
  timeoutMs = 15_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const result = await fn();
    if (result) return result;
    await delay(30);
  }
  throw new Error('Condition not reached before deadline');
}

describe('EventPublishModule integration (replica-set Mongo + RabbitMQ)', () => {
  const originalServiceName = process.env.SERVICE_NAME;
  let mongoHandle: MongoReplicaSetHandle | undefined;
  let rabbitContainer: string | undefined;
  let mongoUri: string;
  let rabbitUri: string;
  let amqpConn: amqp.ChannelModel | undefined;
  let amqpChannel: amqp.Channel | undefined;

  beforeAll(async () => {
    const session = process.env.AO_SESSION_ID ?? `local-jest-${process.pid}`;

    // Start isolated MongoDB replica set via EV1 shared helper
    mongoHandle = await startMongoReplicaSet({ label: session });
    mongoUri = withDatabaseName(mongoHandle.uri, 'events_integration');

    // Start isolated RabbitMQ 4 container
    rabbitContainer = docker(
      'run',
      '--detach',
      '--rm',
      '--label',
      `ao.session=${session}`,
      '--publish',
      '127.0.0.1::5672',
      'rabbitmq:4-alpine',
    );
    const rabbitPort = docker('port', rabbitContainer, '5672/tcp')
      .split(':')
      .at(-1);
    rabbitUri = `amqp://127.0.0.1:${rabbitPort}`;

    const rabbitDeadline = Date.now() + 90_000;
    while (true) {
      try {
        const conn = await amqp.connect(rabbitUri, { timeout: 2000 });
        await conn.close();
        break;
      } catch (error) {
        if (Date.now() >= rabbitDeadline) {
          throw new Error(`RabbitMQ did not become ready: ${error}`);
        }
        await delay(500);
      }
    }

    amqpConn = await amqp.connect(rabbitUri);
    amqpConn.on('error', () => undefined);
    amqpChannel = await amqpConn.createChannel();
    amqpChannel.on('error', () => undefined);
  }, 120_000);

  afterAll(async () => {
    if (originalServiceName === undefined) {
      delete process.env.SERVICE_NAME;
    } else {
      process.env.SERVICE_NAME = originalServiceName;
    }
    resetDecoratedIntegrationEvents();
    try {
      await Promise.race([
        (async () => {
          await amqpChannel?.close().catch(() => undefined);
          await amqpConn?.close().catch(() => undefined);
        })(),
        delay(2000),
      ]);
    } finally {
      if (mongoHandle) {
        await mongoHandle.stop().catch(() => undefined);
      }
      if (rabbitContainer) {
        try {
          docker('rm', '--force', rabbitContainer);
        } catch {
          // already removed
        }
      }
    }
  }, 30_000);

  beforeEach(() => {
    resetDecoratedIntegrationEvents();
  });

  async function drainQueue(queueName: string): Promise<amqp.GetMessage[]> {
    const messages: amqp.GetMessage[] = [];
    while (true) {
      const msg = await amqpChannel!.get(queueName, { noAck: true });
      if (!msg) break;
      messages.push(msg);
    }
    return messages;
  }

  it(
    'commits business write + outbox atomically, relays to RabbitMQ with exact envelope/headers, and rolls back cleanly',
    async () => {
      const source = `svc-commit-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${source}`;
      const observerQueue = `observer.${source}`;
      process.env.SERVICE_NAME = source;

      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: TaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

      const localReceived: unknown[] = [];

      @EventsHandler(TaskCompletedEvent)
      class TaskCompletedLocalHandler implements IEventHandler<TaskCompletedEvent> {
        handle(event: TaskCompletedEvent) {
          localReceived.push(event);
        }
      }

      @EventsHandler(LocalPingEvent)
      class LocalPingHandler implements IEventHandler<LocalPingEvent> {
        handle(event: LocalPingEvent) {
          localReceived.push(event);
        }
      }

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: `${source}.q`,
            exchange,
            timeoutMs: 3000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 50, batchSize: 10, leaseMs: 5000 },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
        providers: [TaskCompletedLocalHandler, LocalPingHandler],
      })
      class TestApp {}

      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(observerQueue, { durable: true });
      await amqpChannel!.bindQueue(observerQueue, exchange, '#');

      const app = await NestFactory.create(TestApp, {
        logger: false,
        abortOnError: false,
      });
      await app.init();

      try {
        const eventBus = app.get(EventBus);
        const uow = app.get(UnitOfWork);
        const connection = app.get<Connection>(getDatabaseConnectionToken());
        const items = connection.db!.collection(`items_${source}`);
        const outbox = connection.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);

        await connection.db!.createCollection(`items_${source}`);

        // Verify TTL (7 days) and FIFO indexes on real Mongo
        const indexes = await outbox.indexes();
        const ttlIndex = indexes.find((i) => i.key.publishedAt === 1);
        expect(ttlIndex?.expireAfterSeconds).toBe(OUTBOX_TTL_SECONDS);
        const fifoIndex = indexes.find(
          (i) =>
            i.key.source === 1 &&
            i.key.status === 1 &&
            i.key.createdAt === 1 &&
            i.key.seq === 1 &&
            i.key._id === 1,
        );
        expect(fifoIndex).toBeDefined();

        // 1. Outside transaction -> synchronous EventOutsideTransactionError
        expect(() =>
          eventBus.publish(
            new TaskCompletedEvent({ taskId: 't-out', projectId: 'p-out' }),
          ),
        ).toThrow(EventOutsideTransactionError);
        expect(await outbox.countDocuments({ source })).toBe(0);

        // 2. Unregistered event -> local only, no outbox, no RabbitMQ
        eventBus.publish(new LocalPingEvent('only-local'));
        expect(localReceived).toHaveLength(1);
        expect((localReceived[0] as LocalPingEvent).value).toBe('only-local');
        expect(await outbox.countDocuments({ source })).toBe(0);

        // 3. Rollback -> no business doc, no outbox row, no local handler, no RabbitMQ msg
        await expect(
          uow.run(async () => {
            await items.insertOne(
              { _id: 'rolled-back' as any },
              { session: uow.currentSession() },
            );
            await eventBus.publish(
              new TaskCompletedEvent({ taskId: 't-rb', projectId: 'p-rb' }),
            );
            throw new Error('force-rollback');
          }),
        ).rejects.toThrow('force-rollback');

        expect(await items.countDocuments({ _id: 'rolled-back' as any })).toBe(0);
        expect(await outbox.countDocuments({ source })).toBe(0);
        expect(localReceived).toHaveLength(1);

        // 4. Commit -> business doc + outbox + relay -> RabbitMQ '#' queue + local handler
        const causationId = randomUUID();
        let publishedEvent!: TaskCompletedEvent;
        await RequestContext.run(
          { requestId: 'req-e2e-1', causationId },
          async () => {
            await uow.run(async () => {
              await items.insertOne(
                { _id: 'committed-1' as any },
                { session: uow.currentSession() },
              );
              publishedEvent = new TaskCompletedEvent({
                taskId: 't-ok',
                projectId: 'p-ok',
              });
              await eventBus.publish(publishedEvent);
              expect(localReceived).toHaveLength(1);
            });
          },
        );

        expect(await items.countDocuments({ _id: 'committed-1' as any })).toBe(1);
        expect(localReceived).toHaveLength(2);
        expect(localReceived[1]).toBe(publishedEvent);

        const delivered = await until(() =>
          amqpChannel!.get(observerQueue, { noAck: true }),
        );
        expect(delivered.fields.routingKey).toBe('task.completed');
        expect(delivered.properties.headers?.['x-rmq-event']).toBe(1);
        expect(delivered.properties.headers?.['x-event-version']).toBe(1);
        expect(delivered.properties.messageId).toBe(publishedEvent.id);
        expect(delivered.properties.correlationId).toBe('req-e2e-1');

        const packet = JSON.parse(delivered.content.toString());
        expect(packet).toEqual({
          pattern: 'task.completed',
          data: {
            id: publishedEvent.id,
            type: 'task',
            action: 'completed',
            version: 1,
            source,
            occurredAt: publishedEvent.occurredAt,
            correlationId: 'req-e2e-1',
            causationId,
            actor: { type: 'system', id: source },
            data: { taskId: 't-ok', projectId: 'p-ok' },
          },
        });

        await until(async () => {
          const row = await outbox.findOne({ _id: publishedEvent.id });
          return row?.status === 'published' && row.publishedAt instanceof Date;
        });

        // 5. Non-mandatory publish with ZERO bound queues still succeeds and marks published
        await amqpChannel!.deleteQueue(observerQueue);
        let unboundEvent!: TaskCompletedEvent;
        await uow.run(async () => {
          unboundEvent = new TaskCompletedEvent({
            taskId: 't-unbound',
            projectId: 'p-unbound',
          });
          await eventBus.publish(unboundEvent);
        });
        await until(async () => {
          const row = await outbox.findOne({ _id: unboundEvent.id });
          return row?.status === 'published';
        });
      } finally {
        await app.close();
        await amqpChannel!.deleteQueue(observerQueue).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    45_000,
  );

  it(
    'two parallel relays do not double-send when healthy and recover after expired lease',
    async () => {
      const source = `svc-concurrent-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${source}`;
      const observerQueue = `observer.${source}`;
      process.env.SERVICE_NAME = source;

      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: TaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: `${source}.q`,
            exchange,
            timeoutMs: 3000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 30, batchSize: 5, leaseMs: 10_000 },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
      })
      class ReplicaApp {}

      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(observerQueue, { durable: true });
      await amqpChannel!.bindQueue(observerQueue, exchange, '#');

      const appA = await NestFactory.create(ReplicaApp, {
        logger: false,
        abortOnError: false,
      });
      const appB = await NestFactory.create(ReplicaApp, {
        logger: false,
        abortOnError: false,
      });
      await appA.init();
      await appB.init();

      try {
        const eventBus = appA.get(EventBus);
        const uow = appA.get(UnitOfWork);
        const connection = appA.get<Connection>(getDatabaseConnectionToken());
        const outbox = connection.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);

        const expectedIds: string[] = [];
        await uow.run(async () => {
          for (let i = 0; i < 12; i++) {
            const ev = new TaskCompletedEvent({
              taskId: `t-${i}`,
              projectId: 'p-concurrent',
            });
            expectedIds.push(ev.id);
            await eventBus.publish(ev);
          }
        });

        await until(async () => {
          const remaining = await outbox.countDocuments({
            source,
            status: 'pending',
          });
          return remaining === 0;
        });

        await delay(150);
        const delivered = await drainQueue(observerQueue);
        const receivedIds = delivered.map(
          (m) => JSON.parse(m.content.toString()).data.id,
        );
        expect(receivedIds).toHaveLength(12);
        expect(new Set(receivedIds).size).toBe(12);
        expect(receivedIds.sort()).toEqual([...expectedIds].sort());

        // Simulated crashed relay: row leased by dead instance with short remaining lease
        const crashedId = randomUUID();
        const now = new Date();
        await outbox.insertOne({
          _id: crashedId,
          source,
          routingKey: 'task.completed',
          envelope: {
            id: crashedId,
            type: 'task',
            action: 'completed',
            version: 1,
            source,
            occurredAt: now.toISOString(),
            correlationId: crashedId,
            actor: { type: 'system', id: source },
            data: { taskId: 't-crash', projectId: 'p-crash' },
          },
          status: 'pending',
          attempts: 0,
          nextAttemptAt: now,
          lastError: null,
          lockedBy: 'dead-relay-instance',
          lockedUntil: new Date(Date.now() + 200),
          createdAt: now,
          publishedAt: null,
        });

        await delay(80);
        expect(await amqpChannel!.get(observerQueue, { noAck: true })).toBe(false);

        const recovered = await until(() =>
          amqpChannel!.get(observerQueue, { noAck: true }),
        );
        expect(JSON.parse(recovered.content.toString()).data.id).toBe(crashedId);
      } finally {
        await appB.close();
        await appA.close();
        await amqpChannel!.deleteQueue(observerQueue).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    45_000,
  );

  it(
    'preserves FIFO order when broker fails and delivers in order after recovery',
    async () => {
      const source = `svc-fifo-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${source}`;
      const observerQueue = `observer.${source}`;
      process.env.SERVICE_NAME = source;

      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: TaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

      let failId: string | undefined;

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: `${source}.q`,
            exchange,
            timeoutMs: 3000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: {
              intervalMs: 60_000,
              batchSize: 10,
              leaseMs: 5000,
              baseBackoffMs: 100,
              maxBackoffMs: 1000,
            },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
      })
      class FifoApp {}

      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(observerQueue, { durable: true });
      await amqpChannel!.bindQueue(observerQueue, exchange, '#');

      const app = await NestFactory.create(FifoApp, {
        logger: false,
        abortOnError: false,
      });
      await app.init();

      try {
        const realRabbit = app.get(RabbitMQService);
        const origPublish = realRabbit.publishEvent.bind(realRabbit);
        jest
          .spyOn(realRabbit, 'publishEvent')
          .mockImplementation(async (event, opts) => {
            if (event.id === failId) {
              throw new Error('simulated broker outage');
            }
            return origPublish(event, opts);
          });

        const relay = app.get(OutboxRelayService);
        const connection = app.get<Connection>(getDatabaseConnectionToken());
        const outbox = connection.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);

        const baseTime = Date.now() - 1000;
        const ids = [randomUUID(), randomUUID(), randomUUID()];
        failId = ids[1];

        for (let i = 0; i < ids.length; i++) {
          const created = new Date(baseTime + i * 10);
          await outbox.insertOne({
            _id: ids[i],
            seq: new Types.ObjectId(),
            source,
            routingKey: 'task.completed',
            envelope: {
              id: ids[i],
              type: 'task',
              action: 'completed',
              version: 1,
              source,
              occurredAt: created.toISOString(),
              correlationId: ids[i],
              actor: { type: 'system', id: source },
              data: { taskId: `fifo-${i}`, projectId: 'p-fifo' },
            },
            status: 'pending',
            attempts: 0,
            nextAttemptAt: created,
            lastError: null,
            lockedBy: null,
            lockedUntil: null,
            createdAt: created,
            publishedAt: null,
          });
        }

        // First batch: #0 succeeds, #1 fails, #2 MUST NOT overtake #1
        await relay.processBatch();
        const afterFirst = await drainQueue(observerQueue);
        expect(
          afterFirst.map((m) => JSON.parse(m.content.toString()).data.id),
        ).toEqual([ids[0]]);
        const row1 = await outbox.findOne({ _id: ids[1] });
        expect(row1?.status).toBe('pending');
        expect(row1?.attempts).toBe(1);
        expect(row1?.lastError).toEqual({
          name: 'Error',
          code: 'UNKNOWN',
          category: 'unknown',
          attempt: 1,
          at: expect.any(String),
          fingerprint: expect.stringMatching(/^[0-9a-f]{16}$/),
        });
        expect(Object.hasOwn(row1!.lastError!, 'message')).toBe(false);
        const row2 = await outbox.findOne({ _id: ids[2] });
        expect(row2?.status).toBe('pending');
        expect(row2?.lockedBy).toBeNull();

        // While #1 is backed off, another tick MUST NOT publish #2
        await relay.processBatch();
        expect(await drainQueue(observerQueue)).toHaveLength(0);

        // Broker recovers & backoff elapses -> #1 then #2 deliver in strict order
        failId = undefined;
        await delay(150);
        await relay.processBatch();
        const afterRecovery = await drainQueue(observerQueue);
        expect(
          afterRecovery.map((m) => JSON.parse(m.content.toString()).data.id),
        ).toEqual([ids[1], ids[2]]);
      } finally {
        await app.close();
        await amqpChannel!.deleteQueue(observerQueue).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    45_000,
  );

  it(
    'publishes via RABBITMQ_URI fallback when service does not import RabbitMQModule',
    async () => {
      const source = `svc-envonly-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${source}`;
      const observerQueue = `observer.${source}`;
      const prevRabbitUri = process.env.RABBITMQ_URI;
      process.env.SERVICE_NAME = source;
      process.env.RABBITMQ_URI = rabbitUri;

      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: TaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 40, batchSize: 10, leaseMs: 5000 },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
      })
      class EnvOnlyApp {}

      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(observerQueue, { durable: true });
      await amqpChannel!.bindQueue(observerQueue, exchange, '#');

      const app = await NestFactory.create(EnvOnlyApp, {
        logger: false,
        abortOnError: false,
      });
      await app.init();

      try {
        const eventBus = app.get(EventBus);
        const uow = app.get(UnitOfWork);
        let ev!: TaskCompletedEvent;
        await uow.run(async () => {
          ev = new TaskCompletedEvent({ taskId: 't-env', projectId: 'p-env' });
          await eventBus.publish(ev);
        });

        const delivered = await until(() =>
          amqpChannel!.get(observerQueue, { noAck: true }),
        );
        expect(delivered.fields.routingKey).toBe('task.completed');
        expect(delivered.properties.headers?.['x-event-version']).toBe(1);
        expect(JSON.parse(delivered.content.toString()).data.id).toBe(ev.id);
      } finally {
        await app.close();
        if (prevRabbitUri === undefined) {
          delete process.env.RABBITMQ_URI;
        } else {
          process.env.RABBITMQ_URI = prevRabbitUri;
        }
        await amqpChannel!.deleteQueue(observerQueue).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    30_000,
  );

  it(
    'EV4 B1+S1: 10 unawaited publishes commit 10/10 outbox rows, rollback leaves 0, transient retry leaves 1, and equal-timestamp reversed UUIDs keep seq FIFO',
    async () => {
      const source = `svc-ev4-b1s1-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${source}`;
      const observerQueue = `observer.${source}`;
      process.env.SERVICE_NAME = source;

      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: TaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

      const localReceived: string[] = [];

      @EventsHandler(TaskCompletedEvent)
      class LocalHandler implements IEventHandler<TaskCompletedEvent> {
        handle(event: TaskCompletedEvent) {
          localReceived.push(event.id);
        }
      }

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: `${source}.q`,
            exchange,
            timeoutMs: 3000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 60_000, batchSize: 20, leaseMs: 5000 },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
        providers: [LocalHandler],
      })
      class B1App {}

      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(observerQueue, { durable: true });
      await amqpChannel!.bindQueue(observerQueue, exchange, '#');

      const app = await NestFactory.create(B1App, {
        logger: false,
        abortOnError: false,
      });
      await app.init();

      try {
        const eventBus = app.get(EventBus);
        const uow = app.get(UnitOfWork);
        const relay = app.get(OutboxRelayService);
        const connection = app.get<Connection>(getDatabaseConnectionToken());
        const items = connection.db!.collection(`items_${source}`);
        const outbox = connection.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);
        await connection.db!.createCollection(`items_${source}`);

        // 10 transactions with UNAWAITED eventBus.publish()
        const tenIds: string[] = [];
        for (let i = 0; i < 10; i++) {
          await uow.run(async () => {
            await items.insertOne(
              { _id: `item-${i}` as any },
              { session: uow.currentSession() },
            );
            const ev = new TaskCompletedEvent({
              taskId: `t-unawaited-${i}`,
              projectId: 'p-b1',
            });
            tenIds.push(ev.id);
            eventBus.publish(ev); // intentionally NOT awaited
          });
        }
        expect(await items.countDocuments({})).toBe(10);
        expect(await outbox.countDocuments({ source })).toBe(10);
        expect(localReceived).toEqual(tenIds);

        // Rollback with unawaited publish -> 0 business rows, 0 outbox rows, 0 local dispatches
        await expect(
          uow.run(async () => {
            await items.insertOne(
              { _id: 'item-rb' as any },
              { session: uow.currentSession() },
            );
            eventBus.publish(
              new TaskCompletedEvent({ taskId: 't-rb', projectId: 'p-b1' }),
            );
            throw new Error('b1-rollback');
          }),
        ).rejects.toThrow('b1-rollback');
        expect(await items.countDocuments({ _id: 'item-rb' as any })).toBe(0);
        expect(await outbox.countDocuments({ source })).toBe(10);
        expect(localReceived).toHaveLength(10);

        // Transient retry with unawaited publish -> exact 1 business row, 1 outbox row, 1 local dispatch
        let failOnce = true;
        let retryEventId = '';
        await uow.run(async () => {
          await items.insertOne(
            { _id: 'item-retry' as any },
            { session: uow.currentSession() },
          );
          const ev = new TaskCompletedEvent({
            taskId: 't-retry',
            projectId: 'p-b1',
          });
          retryEventId = ev.id;
          eventBus.publish(ev);
          if (failOnce) {
            failOnce = false;
            throw Object.assign(new Error('transient write conflict'), {
              errorLabels: ['TransientTransactionError'],
            });
          }
        });
        expect(await items.countDocuments({ _id: 'item-retry' as any })).toBe(1);
        expect(await outbox.countDocuments({ source })).toBe(11);
        expect(localReceived).toHaveLength(11);
        expect(localReceived[10]).toBe(retryEventId);

        // Drain the 11 events first
        await relay.processBatch();
        const batch1 = await drainQueue(observerQueue);
        expect(batch1.map((m) => JSON.parse(m.content.toString()).data.id)).toEqual([
          ...tenIds,
          retryEventId,
        ]);

        // S1: two events with identical createdAt and reversed lexical UUIDs preserve seq FIFO
        const sameTime = new Date(Date.now() - 1000);
        const idHigh = 'ffffffff-ffff-4fff-8fff-ffffffffffff';
        const idLow = '00000000-0000-4000-8000-000000000001';
        const seqFirst = new Types.ObjectId();
        const seqSecond = new Types.ObjectId();
        await outbox.insertMany([
          {
            _id: idHigh,
            seq: seqFirst,
            source,
            routingKey: 'task.completed',
            envelope: {
              id: idHigh,
              type: 'task',
              action: 'completed',
              version: 1,
              source,
              occurredAt: sameTime.toISOString(),
              correlationId: idHigh,
              actor: { type: 'system', id: source },
              data: { taskId: 'first', projectId: 'p-s1' },
            },
            status: 'pending',
            attempts: 0,
            nextAttemptAt: sameTime,
            lastError: null,
            lockedBy: null,
            lockedUntil: null,
            createdAt: sameTime,
            publishedAt: null,
          },
          {
            _id: idLow,
            seq: seqSecond,
            source,
            routingKey: 'task.completed',
            envelope: {
              id: idLow,
              type: 'task',
              action: 'completed',
              version: 1,
              source,
              occurredAt: sameTime.toISOString(),
              correlationId: idLow,
              actor: { type: 'system', id: source },
              data: { taskId: 'second', projectId: 'p-s1' },
            },
            status: 'pending',
            attempts: 0,
            nextAttemptAt: sameTime,
            lastError: null,
            lockedBy: null,
            lockedUntil: null,
            createdAt: sameTime,
            publishedAt: null,
          },
        ]);

        await relay.processBatch();
        const s1Delivered = await drainQueue(observerQueue);
        expect(
          s1Delivered.map((m) => JSON.parse(m.content.toString()).data.id),
        ).toEqual([idHigh, idLow]);
      } finally {
        await app.close();
        await amqpChannel!.deleteQueue(observerQueue).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    45_000,
  );

  it(
    'EV4 B2+S2: expired live relay aborts stale batch without duplicating, slow batch renews lease, and lastError redacts synthetic secrets',
    async () => {
      const source = `svc-ev4-b2s2-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${source}`;
      const observerQueue = `observer.${source}`;
      process.env.SERVICE_NAME = source;

      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: TaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: `${source}.q`,
            exchange,
            timeoutMs: 3000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 60_000, batchSize: 10, leaseMs: 120 },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
      })
      class B2App {}

      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(observerQueue, { durable: true });
      await amqpChannel!.bindQueue(observerQueue, exchange, '#');

      const appA = await NestFactory.create(B2App, {
        logger: false,
        abortOnError: false,
      });
      const appB = await NestFactory.create(B2App, {
        logger: false,
        abortOnError: false,
      });
      await appA.init();
      await appB.init();

      try {
        const eventBus = appA.get(EventBus);
        const uow = appA.get(UnitOfWork);
        const relayA = appA.get(OutboxRelayService);
        const relayB = appB.get(OutboxRelayService);
        const rabbitA = appA.get(RabbitMQService);
        const connection = appA.get<Connection>(getDatabaseConnectionToken());
        const outbox = connection.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);

        // Queue 3 events
        const ids: string[] = [];
        await uow.run(async () => {
          for (let i = 0; i < 3; i++) {
            const ev = new TaskCompletedEvent({
              taskId: `b2-${i}`,
              projectId: 'p-b2',
            });
            ids.push(ev.id);
            eventBus.publish(ev);
          }
        });

        // Pause Relay A right after claiming batch & renewing item #0, before publishing item #1
        // so its lease expires mid-publish of item #0 and Relay B reclaims the remaining rows.
        const origPublishA = rabbitA.publishEvent.bind(rabbitA);
        let pauseFirst = true;
        jest
          .spyOn(rabbitA, 'publishEvent')
          .mockImplementation(async (event, opts) => {
            if (pauseFirst) {
              pauseFirst = false;
              await delay(200); // > 120ms leaseMs
            }
            return origPublishA(event, opts);
          });

        const runA = relayA.processBatch();
        // Wait until lease expires (150ms > 120ms), then let Relay B reclaim & publish all 3
        await delay(150);
        await relayB.processBatch();
        await runA;

        const delivered = await drainQueue(observerQueue);
        const deliveredIds = delivered.map(
          (m) => JSON.parse(m.content.toString()).data.id,
        );
        // Item 0 was in-flight (at-least-once allowed), but items 1 and 2 MUST NOT be replayed by stale Relay A!
        expect(deliveredIds.filter((id) => id === ids[1])).toHaveLength(1);
        expect(deliveredIds.filter((id) => id === ids[2])).toHaveLength(1);
        expect(deliveredIds.length).toBeLessThanOrEqual(4); // at most [0,1,2] + 1 in-flight [0], never [0,1,2,0,1,2]

        // S2: verify persisted lastError in real MongoDB redacts synthetic secrets & truncates <= 500
        const syntheticJwt =
          'eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJ1c2VyLTk5In0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c';
        const syntheticHex = 'deadbeefcafebabe0123456789abcdef0123456789abcdef';
        jest.spyOn(rabbitA, 'publishEvent').mockRejectedValueOnce(
          Object.assign(
            new Error(
              `mongodb://admin:TopSecret123@mongo:27017/pm user=bob.tester@example.com ` +
                `Authorization: Bearer ${syntheticJwt} token=sk_test_1234567890abcdef ` +
                `hash=${syntheticHex} pad=${'Z'.repeat(600)}`,
            ),
            { name: 'AmqpError', code: 'EPIPE' },
          ),
        );

        let errEventId = '';
        await uow.run(async () => {
          const ev = new TaskCompletedEvent({
            taskId: 's2-secret',
            projectId: 'p-s2',
          });
          errEventId = ev.id;
          eventBus.publish(ev);
        });

        await relayA.processBatch();
        const errRow = await outbox.findOne({ _id: errEventId });
        expect(errRow?.lastError).toEqual({
          name: 'AmqpError',
          code: 'EPIPE',
          category: 'broker_unavailable',
          attempt: 1,
          at: expect.any(String),
          fingerprint: expect.stringMatching(/^[0-9a-f]{16}$/),
        });
        expect(Object.hasOwn(errRow!.lastError!, 'message')).toBe(false);
        const serializedErr = JSON.stringify(errRow?.lastError);
        expect(serializedErr).not.toContain('TopSecret123');
        expect(serializedErr).not.toContain('bob.tester@example.com');
        expect(serializedErr).not.toContain(syntheticJwt);
        expect(serializedErr).not.toContain('sk_test_1234567890abcdef');
        expect(serializedErr).not.toContain(syntheticHex);
      } finally {
        await appB.close();
        await appA.close();
        await amqpChannel!.deleteQueue(observerQueue).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    45_000,
  );

  it(
    'EV4 R1+R2+R3: post-completion ALS publish throws synchronously, two-writer cross-process writes deliver in ms time order on real Rabbit, and DB + relay logs redact all secret forms',
    async () => {
      const source = `svc-ev4-r123-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${source}`;
      const observerQueue = `observer.${source}`;
      process.env.SERVICE_NAME = source;

      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: TaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: `${source}.q`,
            exchange,
            timeoutMs: 3000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 60_000, batchSize: 10, leaseMs: 5000 },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
      })
      class R123App {}

      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(observerQueue, { durable: true });
      await amqpChannel!.bindQueue(observerQueue, exchange, '#');

      const app = await NestFactory.create(R123App, {
        logger: false,
        abortOnError: false,
      });
      await app.init();

      try {
        const eventBus = app.get(EventBus);
        const uow = app.get(UnitOfWork);
        const relay = app.get(OutboxRelayService);
        const rabbit = app.get(RabbitMQService);
        const connection = app.get<Connection>(getDatabaseConnectionToken());
        const outbox = connection.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);

        // R1 + G1: callback scheduled inside committed uow.run (timer, promise, AND
        // exact flush->commit microtask window) publishing after flush throws synchronously
        let timerErr: unknown;
        let promiseErr: unknown;
        let microtaskErr: unknown;
        let timerDone!: Promise<void>;
        let promiseDone!: Promise<void>;
        let microtaskDone!: Promise<void>;
        await uow.run(async () => {
          uow.beforeCommit(() => {
            microtaskDone = Promise.resolve()
              .then(() => undefined)
              .then(() => {
                try {
                  eventBus.publish(
                    new TaskCompletedEvent({ taskId: 'late-micro', projectId: 'p-g1' }),
                  );
                } catch (e) {
                  microtaskErr = e;
                }
              });
          });
          timerDone = new Promise<void>((resolve) => {
            setTimeout(() => {
              try {
                eventBus.publish(
                  new TaskCompletedEvent({ taskId: 'late-1', projectId: 'p-r1' }),
                );
              } catch (e) {
                timerErr = e;
              }
              resolve();
            }, 25);
          });
          promiseDone = Promise.resolve()
            .then(() => delay(25))
            .then(() => {
              try {
                eventBus.publish(
                  new TaskCompletedEvent({ taskId: 'late-2', projectId: 'p-r1' }),
                );
              } catch (e) {
                promiseErr = e;
              }
            });
        });
        await Promise.all([timerDone, promiseDone, microtaskDone]);
        expect(microtaskErr).toBeInstanceOf(EventOutsideTransactionError);
        expect(timerErr).toBeInstanceOf(EventOutsideTransactionError);
        expect(promiseErr).toBeInstanceOf(EventOutsideTransactionError);
        expect(await outbox.countDocuments({ source })).toBe(0);

        // R2: two independent writers milliseconds apart in the same second with inverted ObjectId random bytes
        const nowMs = Date.now() - 2000;
        const tWriterA = new Date(nowMs);
        const tWriterB = new Date(nowMs + 35);
        const idWriterA = randomUUID();
        const idWriterB = randomUUID();
        const secHex = Math.floor(nowMs / 1000)
          .toString(16)
          .padStart(8, '0');
        // Writer A has higher random bytes than Writer B in the same second, but earlier createdAt!
        const seqWriterA = new Types.ObjectId(`${secHex}ffffffffff000001`);
        const seqWriterB = new Types.ObjectId(`${secHex}0000000000000001`);

        await outbox.insertMany([
          {
            _id: idWriterB,
            seq: seqWriterB,
            source,
            routingKey: 'task.completed',
            envelope: {
              id: idWriterB,
              type: 'task',
              action: 'completed',
              version: 1,
              source,
              occurredAt: tWriterB.toISOString(),
              correlationId: idWriterB,
              actor: { type: 'system', id: source },
              data: { taskId: 'writer-b', projectId: 'p-r2' },
            },
            status: 'pending',
            attempts: 0,
            nextAttemptAt: tWriterB,
            lastError: null,
            lockedBy: null,
            lockedUntil: null,
            createdAt: tWriterB,
            publishedAt: null,
          },
          {
            _id: idWriterA,
            seq: seqWriterA,
            source,
            routingKey: 'task.completed',
            envelope: {
              id: idWriterA,
              type: 'task',
              action: 'completed',
              version: 1,
              source,
              occurredAt: tWriterA.toISOString(),
              correlationId: idWriterA,
              actor: { type: 'system', id: source },
              data: { taskId: 'writer-a', projectId: 'p-r2' },
            },
            status: 'pending',
            attempts: 0,
            nextAttemptAt: tWriterA,
            lastError: null,
            lockedBy: null,
            lockedUntil: null,
            createdAt: tWriterA,
            publishedAt: null,
          },
        ]);

        await relay.processBatch();
        const r2Delivered = await drainQueue(observerQueue);
        expect(
          r2Delivered.map((m) => JSON.parse(m.content.toString()).data.id),
        ).toEqual([idWriterA, idWriterB]);

        // R3 + Allowlist: foreign error with EV4's 12 leak vectors -> zero secret fragments in Mongo DB row OR captured relay logs, while eventId/source/routingKey remain unmasked
        const secrets = [
          'ev4-nl-secret',
          'ev4-urlenc-secret',
          'ev4-cookie-1',
          'ev4-cookie-2',
          'ev4-digest-resp',
          'ev4-sess-b',
          'ZXZ0ZXN0OmZha2U=',
          'JsonSecretPass1',
          'ev4-escaped-tail',
          'ev4-token',
          'eve@example.com',
          'eyJhbGciOiJIUzI1NiJ9',
          '0123456789abcdef0123456789abcdef',
          'ev4_private_note',
          's7pass',
          'ev4-cause-secret',
        ];
        const richErr = Object.assign(
          new Error(
            '{"password":\n"ev4-nl-secret"}; ' +
              'https://x.local/h?%70assword=ev4-urlenc-secret; ' +
              'Cookie: sid=ev4-cookie-1; rm=ev4-cookie-2; ' +
              'Authorization: Digest username="u", response="ev4-digest-resp"; ' +
              '{"session": {"a": "x", "b": "ev4-sess-b"}}; ' +
              'Authorization: Basic\r\n ZXZ0ZXN0OmZha2U=; ' +
              '{"password":"JsonSecretPass1\\"ev4-escaped-tail"}; ' +
              'bearer=ev4-token eve@example.com eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig123456 ' +
              '0123456789abcdef0123456789abcdef',
          ),
          {
            name: 'ev4_private_note',
            code: 's7pass',
            cause: new Error('password=ev4-cause-secret'),
          },
        );

        const capturedLogs: string[] = [];
        const loggerRef = (relay as unknown as { logger: { warn: Function } }).logger;
        const warnSpy = jest
          .spyOn(Object.getPrototypeOf(Object.getPrototypeOf(loggerRef)), 'warn')
          .mockImplementation((msg: unknown) => {
            capturedLogs.push(String(msg));
          });
        jest.spyOn(rabbit, 'publishEvent').mockRejectedValueOnce(richErr);

        let errId = '';
        await uow.run(async () => {
          const ev = new TaskCompletedEvent({ taskId: 'r3', projectId: 'p-r3' });
          errId = ev.id;
          eventBus.publish(ev);
        });

        try {
          await relay.processBatch();
        } finally {
          warnSpy.mockRestore();
        }

        const errRow = await outbox.findOne({ _id: errId });
        expect(errRow?.lastError).toEqual({
          name: 'Error',
          code: 'UNKNOWN',
          category: 'unknown',
          attempt: 1,
          at: expect.any(String),
          fingerprint: expect.stringMatching(/^[0-9a-f]{16}$/),
        });
        expect(Object.hasOwn(errRow!.lastError!, 'message')).toBe(false);
        const dbJson = JSON.stringify(errRow?.lastError);
        const logText = capturedLogs.join('\n');
        expect(capturedLogs.length).toBeGreaterThanOrEqual(1);
        expect(logText).toContain(errId);
        expect(logText).toContain(source);
        expect(logText).toContain('task.completed');
        for (const s of secrets) {
          expect(dbJson).not.toContain(s);
          expect(logText).not.toContain(s);
        }
      } finally {
        await app.close();
        await amqpChannel!.deleteQueue(observerQueue).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    45_000,
  );
});

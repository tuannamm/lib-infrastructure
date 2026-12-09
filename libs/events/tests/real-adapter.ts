import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { Injectable, Module, type INestApplication } from '@nestjs/common';
import { CqrsModule, EventBus, EventsHandler, type IEventHandler } from '@nestjs/cqrs';
import { Test } from '@nestjs/testing';
import amqp from 'amqplib';
import mongoose from 'mongoose';
import {
  acquireTestInfra,
  withMongoDatabaseName,
  type TestInfraScope,
} from '@lib-infrastructure/jest-preset/test-infra';
import type {
  BootOptions,
  BrokerMode,
  DeliveredMessage,
  EventEnvelope,
  EventPublishAdapter,
  OutboxIndexInfo,
  OutboxRecord,
  RequestContextValues,
  RunningInstance,
} from './contract';
import {
  DEFAULT_EXCHANGE,
  DEFAULT_SERVICE_NAME,
  LocalOnlyEvent,
  OUTBOX_COLLECTION,
  TaskCompletedData,
  TaskCompletedV2Data,
  TimeEntrySubmittedData,
  clonePlain,
  delay,
} from './fixtures';

const DOMAIN_COLLECTION = 'conformance_items';

function extractWireEnvelope(raw: Buffer): EventEnvelope {
  const parsed = JSON.parse(raw.toString('utf8')) as Record<string, unknown>;
  if (
    parsed &&
    typeof parsed === 'object' &&
    typeof parsed.pattern === 'string' &&
    parsed.data &&
    typeof parsed.data === 'object' &&
    typeof (parsed.data as Record<string, unknown>).id === 'string'
  ) {
    return parsed.data as EventEnvelope;
  }
  return parsed as unknown as EventEnvelope;
}

/**
 * Production conformance adapter wired strictly to the FIXED INTERFACES:
 * - @lib-infrastructure/core: RequestContext
 * - @lib-infrastructure/database: DatabaseModule, Entity, Field, MongoDBRepository, UnitOfWork
 * - @lib-infrastructure/events: BaseEvent, IntegrationEvent, EventPublishModule, EventOutsideTransactionError, routingKeyOf
 * - @lib-infrastructure/rabbitmq: RabbitMQModule, RabbitMQService
 */
export async function createRealAdapter(): Promise<EventPublishAdapter> {
  const core = require('@lib-infrastructure/core');
  const database = require('@lib-infrastructure/database');
  const events = require('@lib-infrastructure/events');
  const rabbitmq = require('@lib-infrastructure/rabbitmq');

  if (!core?.RequestContext) {
    throw new Error('Build EV1 @lib-infrastructure/core RequestContext first');
  }
  if (!database?.UnitOfWork) {
    throw new Error('Build EV1 @lib-infrastructure/database UnitOfWork first');
  }
  for (const key of [
    'BaseEvent',
    'IntegrationEvent',
    'EventPublishModule',
    'EventOutsideTransactionError',
    'routingKeyOf',
  ]) {
    if (!events?.[key]) {
      throw new Error(`Build EV2 @lib-infrastructure/events ${key} first`);
    }
  }

  const { RequestContext } = core;
  const { DatabaseModule, Entity, Field, MongoDBRepository, UnitOfWork } =
    database;
  const {
    BaseEvent,
    IntegrationEvent,
    EventPublishModule,
    EventOutsideTransactionError,
    routingKeyOf,
  } = events;
  const { RabbitMQModule, RabbitMQService } = rabbitmq;

  // Define test entity + repository once against base DatabaseModule/MongoDBRepository.
  class ConformanceItem {
    key!: string;
    value!: string;
  }
  Field({ type: String, required: true })(ConformanceItem.prototype, 'key');
  Field({ type: String, required: true })(ConformanceItem.prototype, 'value');
  Entity({ collection: DOMAIN_COLLECTION })(ConformanceItem);

  @Injectable()
  class ConformanceItemRepository extends MongoDBRepository<ConformanceItem> {
    readonly entity = ConformanceItem;
  }

  // Define standard valid integration events once so global decorator registries stay clean.
  class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}
  IntegrationEvent({
    type: 'task',
    action: 'completed',
    version: 1,
    data: TaskCompletedData,
  })(TaskCompletedEvent);

  class TaskCompletedV2Event extends BaseEvent<TaskCompletedV2Data> {}
  IntegrationEvent({
    type: 'task',
    action: 'completed',
    version: 2,
    data: TaskCompletedV2Data,
  })(TaskCompletedV2Event);

  class TimeEntrySubmittedForReviewEvent extends BaseEvent<TimeEntrySubmittedData> {}
  IntegrationEvent({
    type: 'time_entry',
    action: 'submitted_for_review',
    version: 1,
    data: TimeEntrySubmittedData,
  })(TimeEntrySubmittedForReviewEvent);

  const standardEvents = [
    TaskCompletedEvent,
    TaskCompletedV2Event,
    TimeEntrySubmittedForReviewEvent,
  ];

  const existingMongo =
    process.env.EVENTS_TEST_MONGO_URI || process.env.DATABASE_TEST_MONGO_URI;
  const existingRmq = process.env.EVENTS_TEST_RABBITMQ_URI;
  const neededServices: Array<'mongo' | 'rabbitmq'> = [];
  if (!existingMongo) neededServices.push('mongo');
  if (!existingRmq) neededServices.push('rabbitmq');

  const infra: TestInfraScope | undefined =
    neededServices.length > 0
      ? await acquireTestInfra({
          project: 'lib-events',
          suite: 'conformance',
          services: neededServices,
        })
      : undefined;

  let effectiveMongoUri: string;
  let dbName: string;
  let rmqUri: string;
  let adminConn: mongoose.Connection;
  let amqpConn: amqp.ChannelModel;
  let amqpChannel: amqp.Channel;

  try {
    if (existingMongo) {
      dbName = `events_conformance_${randomUUID().replaceAll('-', '')}`;
      effectiveMongoUri = withMongoDatabaseName(existingMongo, dbName);
    } else {
      dbName = infra!.mongo!.dbName;
      effectiveMongoUri = infra!.mongo!.uri;
    }
    rmqUri = existingRmq ?? infra!.rabbitmq!.uri;

    adminConn = mongoose.createConnection(effectiveMongoUri, {
      dbName,
      serverSelectionTimeoutMS: 10_000,
    });
    await adminConn.asPromise();

    amqpConn = await amqp.connect(rmqUri);
    amqpChannel = await amqpConn.createChannel();
    amqpConn.on('error', () => undefined);
    amqpChannel.on('error', () => undefined);
  } catch (error) {
    await infra?.cleanup().catch(() => undefined);
    throw error;
  }

  const initialServiceName = process.env.SERVICE_NAME;
  const restoreServiceName = (): void => {
    if (initialServiceName === undefined) {
      delete process.env.SERVICE_NAME;
    } else {
      process.env.SERVICE_NAME = initialServiceName;
    }
  };

  let observerQueue: string | undefined;
  let observerConsumerTag: string | undefined;
  let observerExchange: string | undefined;
  let delivered: DeliveredMessage[] = [];
  let brokerMode: BrokerMode = { kind: 'ok' };
  let failureCounts = new Map<string, number>();
  let nextRelayIndex = 0;

  async function unbindObserver(): Promise<void> {
    if (observerConsumerTag) {
      await amqpChannel.cancel(observerConsumerTag).catch(() => undefined);
      observerConsumerTag = undefined;
    }
    if (observerQueue) {
      await amqpChannel.deleteQueue(observerQueue).catch(() => undefined);
      observerQueue = undefined;
    }
    observerExchange = undefined;
  }

  async function ensureObserver(
    exchange: string,
    bindCatchAllQueue: boolean,
  ): Promise<void> {
    await amqpChannel.assertExchange(exchange, 'topic', { durable: true });
    if (!bindCatchAllQueue) {
      await unbindObserver();
      return;
    }
    if (observerQueue && observerExchange === exchange) return;
    await unbindObserver();
    const q = await amqpChannel.assertQueue('', {
      exclusive: true,
      autoDelete: true,
    });
    await amqpChannel.bindQueue(q.queue, exchange, '#');
    observerQueue = q.queue;
    observerExchange = exchange;
    const consumed = await amqpChannel.consume(
      q.queue,
      (msg) => {
        if (!msg) return;
        delivered.push({
          exchange: msg.fields.exchange,
          routingKey: msg.fields.routingKey,
          envelope: extractWireEnvelope(msg.content),
          headers: { ...msg.properties.headers },
          receivedAt: Date.now(),
        });
      },
      { noAck: true },
    );
    observerConsumerTag = consumed.consumerTag;
  }

  return {
    name: 'Real @lib-infrastructure/events conformance',
    EventOutsideTransactionError,
    knownEvents: {
      TaskCompletedEvent,
      TaskCompletedV2Event,
      TimeEntrySubmittedForReviewEvent,
      PlainUnregisteredEvent: LocalOnlyEvent,
    },
    routingKeyOf,

    async reset(): Promise<void> {
      brokerMode = { kind: 'ok' };
      failureCounts = new Map();
      delivered = [];
      nextRelayIndex = 0;
      restoreServiceName();
      await unbindObserver();
      const db = adminConn.db;
      if (db) {
        const names = new Set(
          (await db.listCollections().toArray()).map((c) => c.name),
        );
        if (names.has(OUTBOX_COLLECTION)) {
          await db.collection(OUTBOX_COLLECTION).deleteMany({});
        }
        if (names.has(DOMAIN_COLLECTION)) {
          await db.collection(DOMAIN_COLLECTION).deleteMany({});
        }
      }
    },

    async boot(options: BootOptions = {}): Promise<RunningInstance> {
      const exchange = options.exchange ?? DEFAULT_EXCHANGE;
      const bindQueue = options.bindCatchAllQueue ?? true;
      await ensureObserver(exchange, bindQueue);

      const desiredServiceName =
        'serviceName' in options ? options.serviceName : DEFAULT_SERVICE_NAME;
      if (desiredServiceName === undefined) {
        delete process.env.SERVICE_NAME;
      } else {
        process.env.SERVICE_NAME = desiredServiceName;
      }

      const featureEvents: any[] = options.omitRegisteredEvent
        ? standardEvents.slice(1)
        : [...standardEvents];

      let app: INestApplication | undefined;
      const relayIndex = nextRelayIndex++;
      const parkReleases: Array<() => void> = [];

      try {
        if (options.invalidMetadata) {
          class InvalidMetaEvent extends BaseEvent<Record<string, unknown>> {}
          IntegrationEvent({
            ...options.invalidMetadata,
            data: TaskCompletedData,
          })(InvalidMetaEvent);
          featureEvents.push(InvalidMetaEvent);
        }

        if (options.duplicateRegistration) {
          class DuplicateTaskCompletedEvent extends BaseEvent<TaskCompletedData> {}
          IntegrationEvent({
            type: 'task',
            action: 'completed',
            version: 1,
            data: TaskCompletedData,
          })(DuplicateTaskCompletedEvent);
          featureEvents.push(DuplicateTaskCompletedEvent);
        }

        const localIntegration: Array<{
          id: string;
          data: unknown;
          handledAt: number;
        }> = [];
        const localUnregistered: Array<{ note: string; handledAt: number }> =
          [];

        @EventsHandler(TaskCompletedEvent)
        class LocalTaskCompletedHandler
          implements IEventHandler<TaskCompletedEvent>
        {
          handle(event: any): void {
            localIntegration.push({
              id: event.id,
              data: event.data,
              handledAt: Date.now(),
            });
          }
        }

        @EventsHandler(LocalOnlyEvent)
        class LocalOnlyEventHandler implements IEventHandler<LocalOnlyEvent> {
          handle(event: LocalOnlyEvent): void {
            localUnregistered.push({
              note: event.payload.note,
              handledAt: Date.now(),
            });
          }
        }

        const queue = `events-conformance-${randomUUID().slice(0, 8)}`;

        @Module({
          imports: [
            CqrsModule.forRoot(),
            DatabaseModule.forRoot({ uri: effectiveMongoUri }),
            DatabaseModule.forFeature([ConformanceItemRepository]),
            RabbitMQModule.forRoot({
              uri: rmqUri,
              queue,
              exchange,
              startupTimeoutMs: 5_000,
              timeoutMs: 2_000,
            }),
            EventPublishModule.forRoot({
              exchange,
              ...(options.relay ? { relay: options.relay } : {}),
            }),
            EventPublishModule.forFeature(featureEvents),
          ],
          providers: [LocalTaskCompletedHandler, LocalOnlyEventHandler],
        })
        class ConformanceAppModule {}

        const moduleRef = await Test.createTestingModule({
          imports: [ConformanceAppModule],
        }).compile();
        app = moduleRef.createNestApplication({ logger: false });

        // Intercept RabbitMQService.publishEvent before app.init() starts relay timers.
        const rabbit = app.get(RabbitMQService);
        const originalPublishEvent = rabbit.publishEvent.bind(rabbit);
        let crashed = false;
        rabbit.publishEvent = async (event: any, ...rest: any[]) => {
          if (crashed) {
            await new Promise<void>((resolve) => parkReleases.push(resolve));
            return;
          }
          const mode = brokerMode;
          if (mode.kind === 'ok' && mode.delayMs) {
            await delay(mode.delayMs);
          }
          if (mode.kind === 'down') {
            throw new Error(mode.errorMessage ?? 'Broker unavailable');
          }
          if (mode.kind === 'fail-on-event-id' && event?.id === mode.eventId) {
            const seen = failureCounts.get(event.id) ?? 0;
            if (seen < mode.failCount) {
              failureCounts.set(event.id, seen + 1);
              throw new Error(mode.errorMessage ?? 'Injected publish failure');
            }
          }

          await originalPublishEvent(event, ...rest);

          if (
            mode.kind === 'crash-relay-after-publish' &&
            mode.relayIndex === relayIndex &&
            (!mode.eventId || mode.eventId === event?.id)
          ) {
            crashed = true;
            // Park until teardown to model abrupt process death before markPublished.
            await new Promise<void>((resolve) => parkReleases.push(resolve));
          }
        };

        await app.init();

        const uow: any = app.get(UnitOfWork);
        const eventBus = app.get(EventBus);
        const repo: any = app.get(ConformanceItemRepository);

        const publishWithContext = async (
          EventCtor: new (data: any) => any,
          data: object,
          ctx?: RequestContextValues,
        ): Promise<string> => {
          const run = async () => {
            const event = new EventCtor(data);
            await eventBus.publish(event);
            return event.id as string;
          };
          return ctx ? RequestContext.run(ctx, run) : run();
        };

        return {
          relayIndex,
          runInTx<T>(fn: () => Promise<T>, ctx?: RequestContextValues): Promise<T> {
            return ctx
              ? RequestContext.run(ctx, () => uow.run(fn))
              : uow.run(fn);
          },
          runNestedTx<T>(fn: () => Promise<T>): Promise<T> {
            return uow.run(fn);
          },
          inTransaction(): boolean {
            return uow.inTransaction();
          },
          afterCommit(cb: () => void | Promise<void>): void {
            uow.afterCommit(cb);
          },
          async saveDomainItem(key: string, value: string): Promise<void> {
            await repo.create({ key, value });
          },
          async listDomainItems(): Promise<
            Array<{ key: string; value: string }>
          > {
            const docs = await adminConn.db!
              .collection(DOMAIN_COLLECTION)
              .find({})
              .toArray();
            return docs.map((d) => ({
              key: String(d.key),
              value: String(d.value),
            }));
          },
          publishTaskCompleted(data, ctx) {
            return publishWithContext(TaskCompletedEvent, data, ctx);
          },
          publishTaskCompletedV2(data, ctx) {
            return publishWithContext(TaskCompletedV2Event, data, ctx);
          },
          publishTimeEntrySubmitted(data, ctx) {
            return publishWithContext(
              TimeEntrySubmittedForReviewEvent,
              data,
              ctx,
            );
          },
          async publishLocalEvent(payload: { note: string }): Promise<void> {
            await eventBus.publish(new LocalOnlyEvent(payload));
          },
          localIntegrationHandled() {
            return localIntegration.map((e) => ({ ...e }));
          },
          localUnregisteredHandled() {
            return localUnregistered.map((e) => ({ ...e }));
          },
          async close(): Promise<void> {
            while (parkReleases.length > 0) {
              parkReleases.pop()!();
            }
            if (app) {
              await app.close().catch(() => undefined);
              app = undefined;
            }
          },
        };
      } catch (error) {
        while (parkReleases.length > 0) {
          parkReleases.pop()!();
        }
        if (app) {
          await app.close().catch(() => undefined);
        }
        restoreServiceName();
        throw error;
      }
    },

    async listOutbox(): Promise<OutboxRecord[]> {
      const docs = await adminConn.db!
        .collection(OUTBOX_COLLECTION)
        .find({})
        .sort({ createdAt: 1, _id: 1 })
        .toArray();
      return docs.map((doc) => ({
        _id: String(doc._id),
        source: String(doc.source),
        routingKey: String(doc.routingKey),
        envelope: clonePlain(doc.envelope as EventEnvelope),
        status: doc.status as 'pending' | 'published',
        attempts: Number(doc.attempts ?? 0),
        nextAttemptAt: doc.nextAttemptAt ? new Date(doc.nextAttemptAt) : null,
        lastError: doc.lastError != null ? String(doc.lastError) : null,
        lockedBy: doc.lockedBy != null ? String(doc.lockedBy) : null,
        lockedUntil: doc.lockedUntil ? new Date(doc.lockedUntil) : null,
        createdAt: new Date(doc.createdAt),
        publishedAt: doc.publishedAt ? new Date(doc.publishedAt) : null,
      }));
    },

    async insertRawOutbox(record: OutboxRecord): Promise<void> {
      await adminConn.db!
        .collection(OUTBOX_COLLECTION)
        .insertOne(record as any);
    },

    async listOutboxIndexes(): Promise<OutboxIndexInfo[]> {
      const indexes = await adminConn.db!
        .collection(OUTBOX_COLLECTION)
        .indexes();
      return indexes.map((idx) => ({
        key: idx.key as Record<string, number>,
        ...(idx.expireAfterSeconds !== undefined
          ? { expireAfterSeconds: idx.expireAfterSeconds }
          : {}),
      }));
    },

    async listDelivered(): Promise<DeliveredMessage[]> {
      return delivered.map((m) => ({
        ...m,
        envelope: {
          ...m.envelope,
          data: clonePlain(m.envelope.data),
        },
        headers: { ...m.headers },
      }));
    },

    setBrokerMode(mode: BrokerMode): void {
      brokerMode = mode;
      failureCounts = new Map();
    },

    async close(): Promise<void> {
      restoreServiceName();
      try {
        await unbindObserver();
        await amqpChannel.close().catch(() => undefined);
        await amqpConn.close().catch(() => undefined);
      } finally {
        try {
          if (existingMongo && adminConn.readyState === 1) {
            await adminConn.dropDatabase().catch(() => undefined);
          }
          await adminConn.close().catch(() => undefined);
        } finally {
          await infra?.cleanup();
        }
      }
    },
  };
}

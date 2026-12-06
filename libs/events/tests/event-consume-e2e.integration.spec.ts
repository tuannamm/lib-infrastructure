import 'reflect-metadata';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { Controller, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus } from '@nestjs/cqrs';
import {
  Ctx,
  MessagePattern,
  Payload,
  RpcException,
  type RmqContext,
} from '@nestjs/microservices';
import * as amqp from 'amqplib';
import { IsNotEmpty, IsString, IsUUID } from 'class-validator';
import type { Connection } from 'mongoose';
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
import {
  NonRetryableError,
  RabbitMQModule,
  RabbitMQService,
  startRabbitMQ,
  type RmqEvent,
} from '@lib-infrastructure/rabbitmq';
import {
  BaseEvent,
  ConsumedEvent,
  EventConsumeModule,
  EventPublishModule,
  INBOX_COLLECTION,
  IntegrationEvent,
  resetDecoratedIntegrationEvents,
  type ConsumedEnvelope,
  type InboxRecord,
} from '../src';

/** Publisher-side DTO with all 4 fields. */
class PublisherTaskCompletedData {
  @IsUUID('4')
  taskId!: string;

  @IsUUID('4')
  projectId!: string;

  @IsString()
  @IsNotEmpty()
  completedBy!: string;

  @IsString()
  @IsNotEmpty()
  completedAt!: string;
}

/** Consumer-owned subset DTO (only 2 fields needed). */
class TaskCompletedData {
  @IsUUID('4')
  taskId!: string;

  @IsUUID('4')
  projectId!: string;
}

class ProjectProgressUpdatedData {
  @IsUUID('4')
  projectId!: string;

  @IsUUID('4')
  taskId!: string;
}

const docker = (...args: string[]) =>
  execFileSync('docker', args, {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'pipe'],
    timeout: 60_000,
  }).trim();

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function until<T>(
  fn: () =>
    | Promise<T | false | null | undefined>
    | T
    | false
    | null
    | undefined,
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

describe('Event consume E2E integration (C3: Outbox + RabbitMQ TTL/DLQ + Mongo rs0 Inbox)', () => {
  const originalServiceName = process.env.SERVICE_NAME;
  let mongoHandle: MongoReplicaSetHandle | undefined;
  let rabbitContainer: string | undefined;
  let mongoUri: string;
  let rabbitUri: string;
  let amqpConn: amqp.ChannelModel | undefined;
  let amqpChannel: amqp.Channel | undefined;

  beforeAll(async () => {
    const session =
      process.env.AO_SESSION_ID ?? `local-c3-${process.pid}`;
    mongoHandle = await startMongoReplicaSet({ label: session });
    mongoUri = withDatabaseName(mongoHandle.uri, 'events_c3_e2e');

    rabbitContainer = docker(
      'run',
      '--detach',
      '--rm',
      '--name',
      `${session}-c3-rmq-${randomUUID().slice(0, 8)}`,
      '--label',
      `ao.session=${session}`,
      '--publish',
      '127.0.0.1::5672',
      'rabbitmq:3.13-management',
    );
    const rabbitPort = docker('port', rabbitContainer, '5672/tcp')
      .split(':')
      .at(-1);
    rabbitUri = `amqp://127.0.0.1:${rabbitPort}`;

    const deadline = Date.now() + 90_000;
    while (true) {
      try {
        const conn = await amqp.connect(rabbitUri, { timeout: 2000 });
        await conn.close();
        break;
      } catch (error) {
        if (Date.now() >= deadline) {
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

  it(
    'covers all 8 C3 scenarios end-to-end plus unchanged RPC over real Mongo rs0 + RabbitMQ',
    async () => {
      const tag = `c3-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${tag}`;
      const publisherService = `w-resource-${tag}`;
      const consumerService = `w-progress-${tag}`;
      const consumerQueue = `${consumerService}.q`;
      const consumerDlx = `${consumerService}.dlx`;
      const consumerDlq = `${consumerService}.dlq`;
      const followUpObserverQueue = `observer.followup.${tag}`;
      const progressCollectionName = `project_progress_${tag}`;
      const retryDelaysMs = [200, 400, 800];

      // Publisher-side event (registered in PublisherApp only)
      @IntegrationEvent({
        type: 'task',
        action: 'completed',
        version: 1,
        data: PublisherTaskCompletedData,
      })
      class TaskCompletedEvent extends BaseEvent<PublisherTaskCompletedData> {}

      // Control map keyed by taskId to drive deterministic per-scenario behavior
      const behaviorByTaskId = new Map<
        string,
        {
          failCount?: number;
          alwaysFail?: boolean;
          throwNonRetryable?: boolean;
          throwWrappedNonRetryableCause?: boolean;
          publishFollowUp?: boolean;
        }
      >();
      const attemptsByEventId = new Map<string, number>();
      const deliveryHeadersByEventId = new Map<
        string,
        Array<Record<string, unknown>>
      >();
      const receivedEnvelopesByEventId = new Map<
        string,
        ConsumedEnvelope<TaskCompletedData>[]
      >();
      const acksByEventId = new Map<
        string,
        Array<{ replica: string; deliveryTag: number }>
      >();
      const txOverlapByEventId = new Map<
        string,
        {
          enteredReplicas: Set<string>;
          activeInTx: number;
          maxConcurrentInTx: number;
          transientConflictObserved: boolean;
          duplicateKeyObserved: boolean;
          winnerInserted: boolean;
          releaseWinner?: () => void;
          winnerCanContinue: Promise<void>;
        }
      >();

      // --- Publisher app (w-resource-management role) ---
      process.env.SERVICE_NAME = publisherService;

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: `${publisherService}.q`,
            exchange,
            retryDelaysMs: [],
            startupTimeoutMs: 5000,
            timeoutMs: 3000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 40, batchSize: 10, leaseMs: 5000 },
          }),
          EventPublishModule.forFeature([TaskCompletedEvent]),
        ],
      })
      class PublisherApp {}

      const publisherApp = await NestFactory.create(PublisherApp, {
        logger: false,
        abortOnError: false,
      });
      await publisherApp.init();

      // Reset global decorated set before defining consumer's follow-up event
      // so publisher-only TaskCompletedEvent is not flagged as unregistered here.
      resetDecoratedIntegrationEvents();

      @IntegrationEvent({
        type: 'project',
        action: 'progress_updated',
        version: 1,
        data: ProjectProgressUpdatedData,
      })
      class ProjectProgressUpdatedEvent extends BaseEvent<ProjectProgressUpdatedData> {}

      // --- Two consumer replicas (w-progress role) sharing consumerQueue ---
      const createConsumerReplica = async (replicaName: string) => {
        process.env.SERVICE_NAME = consumerService;

        @Controller()
        class TaskCompletedConsumer {
          constructor(
            private readonly uow: UnitOfWork,
            private readonly eventBus: EventBus,
          ) {}

          @ConsumedEvent({
            type: 'task',
            action: 'completed',
            version: 1,
            data: TaskCompletedData,
          })
          async handle(
            @Payload() event: ConsumedEnvelope<TaskCompletedData>,
            @Ctx() ctx: RmqContext,
          ): Promise<void> {
            const msg = ctx.getMessage() as amqp.ConsumeMessage;
            const attempt = (attemptsByEventId.get(event.id) ?? 0) + 1;
            attemptsByEventId.set(event.id, attempt);
            deliveryHeadersByEventId.set(event.id, [
              ...(deliveryHeadersByEventId.get(event.id) ?? []),
              { ...msg.properties.headers },
            ]);
            receivedEnvelopesByEventId.set(event.id, [
              ...(receivedEnvelopesByEventId.get(event.id) ?? []),
              event,
            ]);

            const cfg = behaviorByTaskId.get(event.data.taskId);
            const conn = replicaApp.get<Connection>(
              getDatabaseConnectionToken(),
            );
            const session = this.uow.currentSession();

            await conn.db!.collection(progressCollectionName).updateOne(
              { _id: event.data.projectId as any },
              {
                $inc: { completedCount: 1 },
                $push: { taskIds: event.data.taskId } as any,
              },
              { upsert: true, session },
            );

            if (cfg?.throwNonRetryable) {
              throw new NonRetryableError('secret-domain-rejection=do-not-leak');
            }

            if (cfg?.throwWrappedNonRetryableCause) {
              throw new Error('secret-outer-wrapper=do-not-leak', {
                cause: new NonRetryableError('secret-inner-cause=do-not-leak'),
              });
            }

            if (cfg?.alwaysFail) {
              throw new Error('secret-password=do-not-leak-transient');
            }

            if (cfg?.failCount && attempt <= cfg.failCount) {
              throw new Error(`transient-failure-attempt-${attempt}`);
            }

            if (cfg?.publishFollowUp) {
              this.eventBus.publish(
                new ProjectProgressUpdatedEvent({
                  projectId: event.data.projectId,
                  taskId: event.data.taskId,
                }),
              );
            }
          }

          @MessagePattern('rpc.ping')
          rpcPing(@Payload() payload: { msg: string }) {
            return { pong: payload.msg };
          }

          @MessagePattern('rpc.fail')
          rpcFail() {
            throw new RpcException({ code: 'RPC_EXPECTED_FAIL' });
          }
        }

        @Module({
          imports: [
            CqrsModule.forRoot(),
            DatabaseModule.forRoot({ uri: mongoUri }),
            RabbitMQModule.forRoot({
              uri: rabbitUri,
              queue: consumerQueue,
              exchange,
              dlx: consumerDlx,
              dlq: consumerDlq,
              retryDelaysMs,
              prefetch: 1,
              startupTimeoutMs: 5000,
              timeoutMs: 3000,
            }),
            EventPublishModule.forRoot({
              exchange,
              relay: { intervalMs: 40, batchSize: 10, leaseMs: 5000 },
            }),
            EventPublishModule.forFeature([ProjectProgressUpdatedEvent]),
            EventConsumeModule.forRoot(),
          ],
          controllers: [TaskCompletedConsumer],
        })
        class ConsumerReplicaApp {}

        const replicaApp = await NestFactory.create(ConsumerReplicaApp, {
          logger: false,
          abortOnError: false,
        });
        await replicaApp.init();

        // Instrument real AMQP channel.ack per event id + replica so we prove actual
        // broker ACKs (not merely settle() returning after a channel close).
        const rmqServer = replicaApp.get(RabbitMQService).server as any;
        const origSetupChannel = rmqServer.setupChannel.bind(rmqServer);
        rmqServer.setupChannel = async (
          channel: amqp.Channel,
          callback: () => void,
        ) => {
          const origAck = channel.ack.bind(channel);
          channel.ack = ((msg: amqp.Message, allUpTo?: boolean) => {
            let eventId: string | undefined;
            try {
              eventId = JSON.parse(msg.content.toString())?.data?.id;
            } catch {
              // malformed wire packet
            }
            origAck(msg, allUpTo);
            if (eventId) {
              acksByEventId.set(eventId, [
                ...(acksByEventId.get(eventId) ?? []),
                { replica: replicaName, deliveryTag: msg.fields.deliveryTag },
              ]);
            }
          }) as typeof channel.ack;
          return origSetupChannel(channel, callback);
        };

        // Instrument the replica's event_inbox collection insertOne INSIDE active Mongo
        // transactions so Scenario 2b proves real two-replica transaction overlap,
        // competing WriteConflict (TransientTransactionError) -> UoW retry -> DuplicateKey.
        const replicaConn = replicaApp.get<Connection>(
          getDatabaseConnectionToken(),
        );
        const origCollection = replicaConn.db!.collection.bind(replicaConn.db!);
        const wrappedInbox = new WeakMap<object, object>();
        (replicaConn.db as any).collection = (name: string, ...rest: any[]) => {
          const col = origCollection(name, ...rest);
          if (name !== INBOX_COLLECTION) return col;
          if (!wrappedInbox.has(col)) {
            const origInsertOne = col.insertOne.bind(col);
            const proxy = new Proxy(col, {
              get(target, prop, receiver) {
                if (prop !== 'insertOne') {
                  const val = Reflect.get(target, prop, receiver);
                  return typeof val === 'function' ? val.bind(target) : val;
                }
                return async (doc: InboxRecord, opts?: any) => {
                  const tracker = txOverlapByEventId.get(doc.eventId);
                  if (!tracker) {
                    return origInsertOne(doc, opts);
                  }
                  tracker.enteredReplicas.add(replicaName);
                  tracker.activeInTx++;
                  if (tracker.activeInTx > tracker.maxConcurrentInTx) {
                    tracker.maxConcurrentInTx = tracker.activeInTx;
                  }
                  try {
                    const res = await origInsertOne(doc, opts);
                    // First replica holds its uncommitted Mongo transaction open until
                    // the second replica attempts its competing insert (bounded deadline
                    // so a serialized regression fails fast instead of hanging).
                    if (!tracker.winnerInserted) {
                      tracker.winnerInserted = true;
                      await Promise.race([
                        tracker.winnerCanContinue,
                        delay(2_000),
                      ]);
                    }
                    return res;
                  } catch (error: any) {
                    const labels = error?.errorLabels;
                    const isTransient =
                      (typeof error?.hasErrorLabel === 'function' &&
                        error.hasErrorLabel('TransientTransactionError')) ||
                      (Array.isArray(labels) &&
                        labels.includes('TransientTransactionError'));
                    if (isTransient) {
                      tracker.transientConflictObserved = true;
                      // Competing transaction collided on the uncommitted inbox key;
                      // let the winner commit so UoW retry observes DuplicateKey.
                      tracker.releaseWinner?.();
                    } else if (
                      error?.code === 11000 ||
                      error?.codeName === 'DuplicateKey'
                    ) {
                      tracker.duplicateKeyObserved = true;
                    }
                    throw error;
                  } finally {
                    tracker.activeInTx--;
                  }
                };
              },
            });
            wrappedInbox.set(col, proxy);
          }
          return wrappedInbox.get(col);
        };

        await startRabbitMQ(replicaApp);
        return replicaApp;
      };

      const consumerA = await createConsumerReplica('A');
      const consumerB = await createConsumerReplica('B');

      // Observer queue for Scenario 7 follow-up events
      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(followUpObserverQueue, { durable: true });
      await amqpChannel!.bindQueue(
        followUpObserverQueue,
        exchange,
        'project.progress_updated',
      );

      try {
        const pubUow = publisherApp.get(UnitOfWork);
        const pubEventBus = publisherApp.get(EventBus);
        const pubRabbit = publisherApp.get(RabbitMQService);
        const conn = consumerA.get<Connection>(getDatabaseConnectionToken());
        const inbox = conn.db!.collection<InboxRecord>(INBOX_COLLECTION);
        const progress = conn.db!.collection(progressCollectionName);
        await conn.db!.createCollection(progressCollectionName);

        // ===================================================================
        // Scenarios 1 & 8: Publish TaskCompletedEvent (4 fields) via outbox +
        // relay -> consumer with 2-field TaskCompletedData strips extra fields,
        // writes business row + inbox row exactly once.
        // ===================================================================
        const s1TaskId = randomUUID();
        const s1ProjectId = randomUUID();
        let s1Event!: TaskCompletedEvent;
        process.env.SERVICE_NAME = publisherService;
        await RequestContext.run({ requestId: 'corr-s1' }, async () => {
          await pubUow.run(async () => {
            s1Event = new TaskCompletedEvent({
              taskId: s1TaskId,
              projectId: s1ProjectId,
              completedBy: 'alice',
              completedAt: '2026-12-06T12:00:00.000Z',
            });
            pubEventBus.publish(s1Event);
          });
        });

        await until(async () =>
          inbox.findOne({ _id: `${consumerService}:${s1Event.id}` }),
        );

        expect(attemptsByEventId.get(s1Event.id)).toBe(1);
        const s1Received = receivedEnvelopesByEventId.get(s1Event.id)![0];
        expect(s1Received.data).toBeInstanceOf(TaskCompletedData);
        expect(s1Received.data.taskId).toBe(s1TaskId);
        expect(s1Received.data.projectId).toBe(s1ProjectId);
        expect(Object.hasOwn(s1Received.data, 'completedBy')).toBe(false);
        expect(Object.hasOwn(s1Received.data, 'completedAt')).toBe(false);

        const s1Progress = await progress.findOne({ _id: s1ProjectId as any });
        expect(s1Progress?.completedCount).toBe(1);
        expect(s1Progress?.taskIds).toEqual([s1TaskId]);
        expect(
          await amqpChannel!.get(consumerDlq, { noAck: true }),
        ).toBe(false);

        const assertQueuesDrained = async () => {
          const trackedQueues = [
            consumerQueue,
            ...retryDelaysMs.map((delayMs) => `${consumerQueue}.retry.${delayMs}ms`),
            consumerDlq,
          ];
          await until(async () => {
            if (
              (consumerA.get(RabbitMQService).server as any).active !== 0 ||
              (consumerB.get(RabbitMQService).server as any).active !== 0
            ) {
              return false;
            }
            const raw = docker(
              'exec',
              rabbitContainer!,
              'rabbitmqctl',
              'list_queues',
              '--silent',
              '--formatter',
              'json',
              'name',
              'messages',
              'messages_ready',
              'messages_unacknowledged',
            );
            const listed = JSON.parse(raw) as Array<{
              name: string;
              messages: number;
              messages_ready: number;
              messages_unacknowledged: number;
            }>;
            for (const qName of trackedQueues) {
              const info = listed.find((q) => q.name === qName);
              if (
                !info ||
                info.messages !== 0 ||
                info.messages_ready !== 0 ||
                info.messages_unacknowledged !== 0
              ) {
                return false;
              }
            }
            return true;
          }, 10_000);
        };

        // ===================================================================
        // Scenario 2: Duplicate delivery — sequential AND concurrent (2 replicas)
        // -> in-transaction barrier proves real two-replica Mongo tx overlap,
        // competing WriteConflict + UoW retry + DuplicateKey, real channel.ack
        // on both deliveries, 0 ready/unacked/retry/DLQ on broker, 1 business effect.
        // ===================================================================
        // 2a. Sequential redelivery of exact same s1Event envelope
        await until(() => (acksByEventId.get(s1Event.id)?.length ?? 0) === 1);
        const s1WireEvent: RmqEvent = {
          id: s1Event.id,
          type: 'task',
          action: 'completed',
          version: 1,
          source: publisherService,
          occurredAt: s1Event.occurredAt,
          correlationId: 'corr-s1',
          actor: { type: 'system', id: publisherService },
          data: {
            taskId: s1TaskId,
            projectId: s1ProjectId,
            completedBy: 'alice',
            completedAt: '2026-12-06T12:00:00.000Z',
          },
        };
        await pubRabbit.publishEvent(s1WireEvent, { exchange });
        await until(() => (acksByEventId.get(s1Event.id)?.length ?? 0) === 2);
        await assertQueuesDrained();
        expect(attemptsByEventId.get(s1Event.id)).toBe(1);
        const s1ProgressAfterDup = await progress.findOne({
          _id: s1ProjectId as any,
        });
        expect(s1ProgressAfterDup?.completedCount).toBe(1);

        // 2b. Concurrent duplicate delivery across 2 consumer replicas with in-tx overlap barrier
        const s2TaskId = randomUUID();
        const s2ProjectId = randomUUID();
        const s2EventId = randomUUID();
        let releaseWinner!: () => void;
        const winnerCanContinue = new Promise<void>((resolve) => {
          releaseWinner = resolve;
        });
        const s2Tracker = {
          enteredReplicas: new Set<string>(),
          activeInTx: 0,
          maxConcurrentInTx: 0,
          transientConflictObserved: false,
          duplicateKeyObserved: false,
          winnerInserted: false,
          releaseWinner,
          winnerCanContinue,
        };
        txOverlapByEventId.set(s2EventId, s2Tracker);

        const s2WireEvent: RmqEvent = {
          id: s2EventId,
          type: 'task',
          action: 'completed',
          version: 1,
          source: publisherService,
          occurredAt: new Date().toISOString(),
          correlationId: `corr-${s2EventId}`,
          actor: { type: 'system', id: publisherService },
          data: { taskId: s2TaskId, projectId: s2ProjectId },
        };
        await Promise.all([
          pubRabbit.publishEvent(s2WireEvent, { exchange }),
          pubRabbit.publishEvent(s2WireEvent, { exchange }),
        ]);

        // Wait until BOTH duplicates have been ACKed on the real AMQP channels.
        await until(
          () => (acksByEventId.get(s2EventId)?.length ?? 0) === 2,
          10_000,
        );
        // Must prove genuine overlapping Mongo inbox transactions across both replicas.
        expect(s2Tracker.enteredReplicas).toEqual(new Set(['A', 'B']));
        expect(s2Tracker.maxConcurrentInTx).toBe(2);
        expect(s2Tracker.transientConflictObserved).toBe(true);
        expect(s2Tracker.duplicateKeyObserved).toBe(true);
        const s2Acks = acksByEventId.get(s2EventId)!;
        expect(s2Acks.map((a) => a.replica).sort()).toEqual(['A', 'B']);
        await assertQueuesDrained();

        expect(attemptsByEventId.get(s2EventId)).toBe(1);
        const s2Progress = await progress.findOne({ _id: s2ProjectId as any });
        expect(s2Progress?.completedCount).toBe(1);
        expect(s2Progress?.taskIds).toEqual([s2TaskId]);
        expect(
          await inbox.countDocuments({ _id: `${consumerService}:${s2EventId}` }),
        ).toBe(1);

        // ===================================================================
        // Scenario 3: Handler fails 2 times then succeeds on 3rd attempt
        // -> passes through retry tiers 1 (200ms) and 2 (400ms), then ACKs.
        // ===================================================================
        const s3TaskId = randomUUID();
        const s3ProjectId = randomUUID();
        const s3EventId = randomUUID();
        behaviorByTaskId.set(s3TaskId, { failCount: 2 });
        await pubRabbit.publishEvent(
          {
            id: s3EventId,
            type: 'task',
            action: 'completed',
            version: 1,
            source: publisherService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${s3EventId}`,
            actor: { type: 'system', id: publisherService },
            data: { taskId: s3TaskId, projectId: s3ProjectId },
          },
          { exchange },
        );

        await until(
          async () => inbox.findOne({ _id: `${consumerService}:${s3EventId}` }),
          10_000,
        );

        expect(attemptsByEventId.get(s3EventId)).toBe(3);
        const s3Headers = deliveryHeadersByEventId.get(s3EventId)!;
        expect(s3Headers[1]['x-retry-count']).toBe(1);
        expect(s3Headers[2]['x-retry-count']).toBe(2);
        const s3Progress = await progress.findOne({ _id: s3ProjectId as any });
        expect(s3Progress?.completedCount).toBe(1);
        expect(
          await amqpChannel!.get(consumerDlq, { noAck: true }),
        ).toBe(false);

        // ===================================================================
        // Scenarios 4 & 6: Handler writes business doc then always fails
        // -> 3 retries (4 total attempts) -> DLQ with attempts-exhausted &
        // safe x-error (no free text), AND 0 business rows + 0 inbox rows.
        // ===================================================================
        const s4TaskId = randomUUID();
        const s4ProjectId = randomUUID();
        const s4EventId = randomUUID();
        behaviorByTaskId.set(s4TaskId, { alwaysFail: true });
        await pubRabbit.publishEvent(
          {
            id: s4EventId,
            type: 'task',
            action: 'completed',
            version: 1,
            source: publisherService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${s4EventId}`,
            actor: { type: 'system', id: publisherService },
            data: { taskId: s4TaskId, projectId: s4ProjectId },
          },
          { exchange },
        );

        const s4Dead = await until(
          () => amqpChannel!.get(consumerDlq, { noAck: true }),
          10_000,
        );
        expect(attemptsByEventId.get(s4EventId)).toBe(4);
        expect(s4Dead.properties.headers?.['x-failure-reason']).toBe(
          'attempts-exhausted',
        );
        expect(s4Dead.properties.headers?.['x-retry-count']).toBe(3);
        const s4ErrorRaw = String(s4Dead.properties.headers?.['x-error'] ?? '');
        const s4Error = JSON.parse(s4ErrorRaw);
        expect(Object.keys(s4Error).sort()).toEqual([
          'category',
          'code',
          'fingerprint',
          'name',
        ]);
        expect(s4ErrorRaw).not.toMatch(/secret-password|do-not-leak/);
        // Scenario 6 proof: business write AND inbox row were rolled back
        expect(
          await progress.countDocuments({ _id: s4ProjectId as any }),
        ).toBe(0);
        expect(
          await inbox.countDocuments({ _id: `${consumerService}:${s4EventId}` }),
        ).toBe(0);

        // ===================================================================
        // Scenario 5: Invalid data, wrong version, and handler-thrown
        // NonRetryableError -> DLQ immediately via C1's NonRetryableEventFilter
        // (x-failure-reason: non-retryable, x-retry-count: 0, safe x-error).
        // ===================================================================
        // 5a. Invalid data
        const s5BadDataId = randomUUID();
        await pubRabbit.publishEvent(
          {
            id: s5BadDataId,
            type: 'task',
            action: 'completed',
            version: 1,
            source: publisherService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${s5BadDataId}`,
            actor: { type: 'system', id: publisherService },
            data: { taskId: 'not-a-uuid', projectId: randomUUID() },
          },
          { exchange },
        );
        const deadBadData = await until(() =>
          amqpChannel!.get(consumerDlq, { noAck: true }),
        );
        expect(attemptsByEventId.get(s5BadDataId)).toBeUndefined();
        expect(deadBadData.properties.headers?.['x-failure-reason']).toBe(
          'non-retryable',
        );
        expect(deadBadData.properties.headers?.['x-retry-count']).toBe(0);
        expect(deadBadData.properties.headers?.['x-death']).toBeUndefined();
        expect(
          JSON.parse(String(deadBadData.properties.headers?.['x-error'])),
        ).toEqual(
          expect.objectContaining({
            name: expect.any(String),
            code: expect.any(String),
            category: expect.any(String),
            fingerprint: expect.any(String),
          }),
        );
        expect(
          await inbox.countDocuments({
            _id: `${consumerService}:${s5BadDataId}`,
          }),
        ).toBe(0);

        // 5b. Wrong version
        const s5BadVersionId = randomUUID();
        await pubRabbit.publishEvent(
          {
            id: s5BadVersionId,
            type: 'task',
            action: 'completed',
            version: 2,
            source: publisherService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${s5BadVersionId}`,
            actor: { type: 'system', id: publisherService },
            data: { taskId: randomUUID(), projectId: randomUUID() },
          },
          { exchange },
        );
        const deadBadVersion = await until(() =>
          amqpChannel!.get(consumerDlq, { noAck: true }),
        );
        expect(attemptsByEventId.get(s5BadVersionId)).toBeUndefined();
        expect(deadBadVersion.properties.headers?.['x-failure-reason']).toBe(
          'non-retryable',
        );
        expect(deadBadVersion.properties.headers?.['x-retry-count']).toBe(0);
        expect(deadBadVersion.properties.headers?.['x-death']).toBeUndefined();

        // 5c. Handler-thrown NonRetryableError (must also roll back business write & inbox)
        const s5HandlerNrTaskId = randomUUID();
        const s5HandlerNrProjectId = randomUUID();
        const s5HandlerNrId = randomUUID();
        behaviorByTaskId.set(s5HandlerNrTaskId, { throwNonRetryable: true });
        await pubRabbit.publishEvent(
          {
            id: s5HandlerNrId,
            type: 'task',
            action: 'completed',
            version: 1,
            source: publisherService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${s5HandlerNrId}`,
            actor: { type: 'system', id: publisherService },
            data: {
              taskId: s5HandlerNrTaskId,
              projectId: s5HandlerNrProjectId,
            },
          },
          { exchange },
        );
        const deadHandlerNr = await until(() =>
          amqpChannel!.get(consumerDlq, { noAck: true }),
        );
        expect(attemptsByEventId.get(s5HandlerNrId)).toBe(1);
        expect(deadHandlerNr.properties.headers?.['x-failure-reason']).toBe(
          'non-retryable',
        );
        expect(deadHandlerNr.properties.headers?.['x-retry-count']).toBe(0);
        expect(deadHandlerNr.properties.headers?.['x-death']).toBeUndefined();
        expect(
          String(deadHandlerNr.properties.headers?.['x-error']),
        ).not.toMatch(/secret-domain-rejection|do-not-leak/);
        expect(
          await progress.countDocuments({ _id: s5HandlerNrProjectId as any }),
        ).toBe(0);
        expect(
          await inbox.countDocuments({
            _id: `${consumerService}:${s5HandlerNrId}`,
          }),
        ).toBe(0);

        // 5d. Ordinary Error wrapping a NonRetryableError cause -> immediate DLQ, no retry, rolled back
        const s5CauseTaskId = randomUUID();
        const s5CauseProjectId = randomUUID();
        const s5CauseId = randomUUID();
        behaviorByTaskId.set(s5CauseTaskId, {
          throwWrappedNonRetryableCause: true,
        });
        await pubRabbit.publishEvent(
          {
            id: s5CauseId,
            type: 'task',
            action: 'completed',
            version: 1,
            source: publisherService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${s5CauseId}`,
            actor: { type: 'system', id: publisherService },
            data: {
              taskId: s5CauseTaskId,
              projectId: s5CauseProjectId,
            },
          },
          { exchange },
        );
        const deadCauseNr = await until(() =>
          amqpChannel!.get(consumerDlq, { noAck: true }),
        );
        expect(attemptsByEventId.get(s5CauseId)).toBe(1);
        expect(deadCauseNr.properties.headers?.['x-failure-reason']).toBe(
          'non-retryable',
        );
        expect(deadCauseNr.properties.headers?.['x-retry-count']).toBe(0);
        expect(deadCauseNr.properties.headers?.['x-death']).toBeUndefined();
        expect(
          String(deadCauseNr.properties.headers?.['x-error']),
        ).not.toMatch(/secret-outer-wrapper|secret-inner-cause|do-not-leak/);
        expect(
          await progress.countDocuments({ _id: s5CauseProjectId as any }),
        ).toBe(0);
        expect(
          await inbox.countDocuments({
            _id: `${consumerService}:${s5CauseId}`,
          }),
        ).toBe(0);

        // ===================================================================
        // Scenario 7: Handler publishes follow-up event via EventBus + Outbox
        // -> relayed event has causationId === originalEvent.id, same
        // correlationId, AND preserves original actor.
        // ===================================================================
        const s7TaskId = randomUUID();
        const s7ProjectId = randomUUID();
        const s7Actor = { type: 'user' as const, id: 'user-chain-7' };
        behaviorByTaskId.set(s7TaskId, { publishFollowUp: true });
        let s7Event!: TaskCompletedEvent;
        process.env.SERVICE_NAME = publisherService;
        await RequestContext.run(
          { requestId: 'corr-chain-7', actor: s7Actor },
          async () => {
            await pubUow.run(async () => {
              s7Event = new TaskCompletedEvent({
                taskId: s7TaskId,
                projectId: s7ProjectId,
                completedBy: 'bob',
                completedAt: '2026-12-06T12:05:00.000Z',
              });
              pubEventBus.publish(s7Event);
            });
          },
        );

        const followUpMsg = await until(
          () => amqpChannel!.get(followUpObserverQueue, { noAck: true }),
          10_000,
        );
        expect(followUpMsg.fields.routingKey).toBe('project.progress_updated');
        const followUpPacket = JSON.parse(followUpMsg.content.toString());
        expect(followUpPacket.data.correlationId).toBe('corr-chain-7');
        expect(followUpPacket.data.causationId).toBe(s7Event.id);
        expect(followUpPacket.data.actor).toEqual(s7Actor);
        expect(followUpPacket.data.data).toEqual({
          projectId: s7ProjectId,
          taskId: s7TaskId,
        });

        // ===================================================================
        // RPC sanity check: unchanged alongside NonRetryableEventFilter
        // ===================================================================
        const rpcRes = await pubRabbit.send(consumerQueue, 'rpc.ping', {
          msg: 'hello',
        });
        expect(rpcRes).toEqual({ pong: 'hello' });
        await expect(
          pubRabbit.send(consumerQueue, 'rpc.fail', {}),
        ).rejects.toMatchObject({ code: 'RPC_EXPECTED_FAIL' });
      } finally {
        await consumerB.close();
        await consumerA.close();
        await publisherApp.close();
        await amqpChannel!
          .deleteQueue(followUpObserverQueue)
          .catch(() => undefined);
        await amqpChannel!.deleteQueue(consumerQueue).catch(() => undefined);
        await amqpChannel!.deleteQueue(consumerDlq).catch(() => undefined);
        for (const delayMs of retryDelaysMs) {
          await amqpChannel!
            .deleteQueue(`${consumerQueue}.retry.${delayMs}ms`)
            .catch(() => undefined);
        }
        await amqpChannel!.deleteExchange(consumerDlx).catch(() => undefined);
        await amqpChannel!.deleteExchange(exchange).catch(() => undefined);
      }
    },
    60_000,
  );
});

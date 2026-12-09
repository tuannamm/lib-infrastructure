import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import { Catch, Controller, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus } from '@nestjs/cqrs';
import {
  EventPattern,
  Payload,
  Server,
  type CustomTransportStrategy,
  type RpcExceptionFilter,
} from '@nestjs/microservices';
import { IsUUID } from 'class-validator';
import type { Connection } from 'mongoose';
import { isObservable, lastValueFrom, of, throwError } from 'rxjs';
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
  isNonRetryableError,
  NonRetryableError,
} from '@lib-infrastructure/rabbitmq';
import {
  BaseEvent,
  ConsumedEvent,
  EventConsumeModule,
  EventPublishModule,
  INBOX_COLLECTION,
  INBOX_TTL_SECONDS,
  IntegrationEvent,
  OUTBOX_COLLECTION,
  resetDecoratedIntegrationEvents,
  type ConsumedEnvelope,
  type InboxRecord,
  type OutboxRecord,
} from '../src';

/** Consumer-owned subset of TaskCompletedEvent payload. */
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
  lastTaskId!: string;
}

@Catch()
class PassthroughRpcFilter implements RpcExceptionFilter {
  catch(exception: unknown) {
    return throwError(() => exception);
  }
}

class InMemoryMicroserviceServer
  extends Server
  implements CustomTransportStrategy
{
  override listen(callback: () => void): void {
    callback();
  }

  override close(): void {
    // no-op
  }

  override on(): this {
    return this;
  }

  override unwrap<T>(): T {
    return this as unknown as T;
  }

  async dispatchEvent(pattern: string, payload: unknown): Promise<unknown> {
    const handler = this.getHandlerByPattern(pattern);
    if (!handler) {
      throw new Error(`No handler registered for pattern "${pattern}"`);
    }
    const result = await handler(payload, { pattern });
    const stream$ = isObservable(result) ? result : of(result);
    return lastValueFrom(stream$, { defaultValue: undefined });
  }
}

const delay = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function makeTaskCompletedEnvelope(
  overrides: Record<string, unknown> = {},
): Record<string, unknown> {
  const id = randomUUID();
  return {
    id,
    type: 'task',
    action: 'completed',
    version: 1,
    source: 'w-resource-management',
    occurredAt: new Date().toISOString(),
    correlationId: `corr-${id}`,
    actor: { type: 'user', id: 'user-consume-default' },
    data: {
      taskId: randomUUID(),
      projectId: randomUUID(),
    },
    ...overrides,
  };
}

describe('EventConsumeModule integration (real MongoDB replica set)', () => {
  const originalServiceName = process.env.SERVICE_NAME;
  let mongoHandle: MongoReplicaSetHandle | undefined;
  let mongoUri: string;

  beforeAll(async () => {
    const session = process.env.AO_SESSION_ID ?? `local-jest-${process.pid}`;
    mongoHandle = await startMongoReplicaSet({ label: session });
    mongoUri = withDatabaseName(mongoHandle.uri, 'events_consume_integration');
  }, 120_000);

  afterAll(async () => {
    if (originalServiceName === undefined) {
      delete process.env.SERVICE_NAME;
    } else {
      process.env.SERVICE_NAME = originalServiceName;
    }
    resetDecoratedIntegrationEvents();
    if (mongoHandle) {
      await mongoHandle.stop().catch(() => undefined);
    }
  }, 30_000);

  beforeEach(() => {
    resetDecoratedIntegrationEvents();
  });

  it(
    'creates 30-day TTL index on processedAt, strips extra fields, deduplicates sequential and concurrent deliveries, and keeps plain @EventPattern unchanged',
    async () => {
      const consumerName = `svc-consume-${randomUUID().slice(0, 8)}`;
      const progressCollectionName = `progress_${consumerName}`;
      process.env.SERVICE_NAME = consumerName;

      const server = new InMemoryMicroserviceServer();
      const receivedEvents: ConsumedEnvelope<TaskCompletedData>[] = [];
      const plainEvents: unknown[] = [];
      let handlerDelayMs = 0;

      @Controller()
      class TaskCompletedConsumer {
        constructor(private readonly uow: UnitOfWork) {}

        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async handle(
          @Payload() event: ConsumedEnvelope<TaskCompletedData>,
        ): Promise<void> {
          receivedEvents.push(event);
          const session = this.uow.currentSession();
          const conn = app.get<Connection>(getDatabaseConnectionToken());
          await conn.db!.collection(progressCollectionName).updateOne(
            { _id: event.data.projectId as any },
            {
              $inc: { completedCount: 1 },
              $push: { taskIds: event.data.taskId } as any,
            },
            { upsert: true, session },
          );
          if (handlerDelayMs > 0) {
            await delay(handlerDelayMs);
          }
        }

        @EventPattern('plain.heartbeat')
        async handlePlain(@Payload() payload: unknown): Promise<void> {
          plainEvents.push(payload);
        }
      }

      @Module({
        imports: [
          DatabaseModule.forRoot({ uri: mongoUri }),
          EventConsumeModule.forRoot(),
        ],
        controllers: [TaskCompletedConsumer],
      })
      class ConsumerApp {}

      const app = await NestFactory.create(ConsumerApp, {
        logger: false,
        abortOnError: false,
      });
      const ms = app.connectMicroservice(
        { strategy: server },
        { deferInitialization: true },
      );
      ms.useGlobalFilters(new PassthroughRpcFilter());
      await app.startAllMicroservices();

      try {
        const connection = app.get<Connection>(getDatabaseConnectionToken());
        const inbox = connection.db!.collection<InboxRecord>(INBOX_COLLECTION);
        const progress = connection.db!.collection(progressCollectionName);
        await connection.db!.createCollection(progressCollectionName);

        // 1. TTL index on processedAt exists with 30-day default
        const indexes = await inbox.indexes();
        const ttlIndex = indexes.find((idx) => idx.key.processedAt === 1);
        expect(ttlIndex).toBeDefined();
        expect(ttlIndex?.expireAfterSeconds).toBe(INBOX_TTL_SECONDS);

        // 2. Extra publisher fields ignored/stripped & sequential dedupe
        const taskId = randomUUID();
        const projectId = randomUUID();
        const envelope1 = makeTaskCompletedEnvelope({
          approval: { intent: 'reassign', approvers: ['legacy-manager'] },
          futureMetadata: { ignored: true },
          data: {
            taskId,
            projectId,
            completedBy: 'user-123',
            completedAt: '2026-12-06T12:00:00.000Z',
          },
        });

        await server.dispatchEvent('task.completed', envelope1);
        await server.dispatchEvent('task.completed', envelope1);

        expect(receivedEvents).toHaveLength(1);
        expect(receivedEvents[0]).not.toHaveProperty('approval');
        expect(receivedEvents[0]).not.toHaveProperty('futureMetadata');
        expect(receivedEvents[0].data).toBeInstanceOf(TaskCompletedData);
        expect(receivedEvents[0].data.taskId).toBe(taskId);
        expect(receivedEvents[0].data.projectId).toBe(projectId);
        expect(Object.hasOwn(receivedEvents[0].data, 'completedBy')).toBe(
          false,
        );
        expect(Object.hasOwn(receivedEvents[0].data, 'completedAt')).toBe(
          false,
        );

        const progressDoc1 = await progress.findOne({ _id: projectId as any });
        expect(progressDoc1?.completedCount).toBe(1);
        expect(progressDoc1?.taskIds).toEqual([taskId]);

        const inboxDoc1 = await inbox.findOne({
          _id: `${consumerName}:${envelope1.id}`,
        });
        expect(inboxDoc1).toEqual({
          _id: `${consumerName}:${envelope1.id}`,
          consumer: consumerName,
          eventId: envelope1.id,
          routingKey: 'task.completed',
          version: 1,
          source: 'w-resource-management',
          processedAt: expect.any(Date),
        });

        // 3. Concurrent duplicate consumes -> handler business effect happens EXACTLY ONCE
        const concurrentProjectId = randomUUID();
        const concurrentTaskId = randomUUID();
        const envelope2 = makeTaskCompletedEnvelope({
          data: {
            taskId: concurrentTaskId,
            projectId: concurrentProjectId,
          },
        });

        const beforeConcurrentCalls = receivedEvents.length;
        handlerDelayMs = 25;
        await Promise.all([
          server.dispatchEvent('task.completed', envelope2),
          server.dispatchEvent('task.completed', envelope2),
        ]);
        handlerDelayMs = 0;

        expect(receivedEvents.length - beforeConcurrentCalls).toBe(1);
        const progressDoc2 = await progress.findOne({
          _id: concurrentProjectId as any,
        });
        expect(progressDoc2?.completedCount).toBe(1);
        expect(progressDoc2?.taskIds).toEqual([concurrentTaskId]);
        expect(
          await inbox.countDocuments({
            _id: `${consumerName}:${envelope2.id}`,
          }),
        ).toBe(1);

        // 4. Wrong version and invalid data throw NonRetryableError with zero inbox rows
        const badVersionEnvelope = makeTaskCompletedEnvelope({ version: 2 });
        let versionErr: unknown;
        try {
          await server.dispatchEvent('task.completed', badVersionEnvelope);
        } catch (err) {
          versionErr = err;
        }
        expect(versionErr).toBeInstanceOf(NonRetryableError);
        expect((versionErr as NonRetryableError).reason).toBe(
          'unsupported-version',
        );
        expect(isNonRetryableError(versionErr)).toBe(true);
        expect(
          await inbox.countDocuments({
            _id: `${consumerName}:${badVersionEnvelope.id}`,
          }),
        ).toBe(0);

        const badDataEnvelope = makeTaskCompletedEnvelope({
          data: { taskId: 'not-a-uuid', projectId: randomUUID() },
        });
        let dataErr: unknown;
        try {
          await server.dispatchEvent('task.completed', badDataEnvelope);
        } catch (err) {
          dataErr = err;
        }
        expect(dataErr).toBeInstanceOf(NonRetryableError);
        expect((dataErr as NonRetryableError).reason).toBe('invalid-data');
        expect(isNonRetryableError(dataErr)).toBe(true);
        expect(
          await inbox.countDocuments({
            _id: `${consumerName}:${badDataEnvelope.id}`,
          }),
        ).toBe(0);

        // 5. Plain @EventPattern works unchanged without writing to event_inbox
        const inboxBeforePlain = await inbox.countDocuments({
          consumer: consumerName,
        });
        await server.dispatchEvent('plain.heartbeat', { tick: 1 });
        await server.dispatchEvent('plain.heartbeat', { tick: 2 });
        expect(plainEvents).toEqual([{ tick: 1 }, { tick: 2 }]);
        expect(
          await inbox.countDocuments({ consumer: consumerName }),
        ).toBe(inboxBeforePlain);
      } finally {
        await app.close();
      }
    },
    45_000,
  );

  it(
    'rolls back business write, inbox row, and follow-up outbox event on handler error, and propagates RequestContext correlationId/causationId to outbox on success',
    async () => {
      const consumerName = `svc-ctx-rb-${randomUUID().slice(0, 8)}`;
      const progressCollectionName = `progress_${consumerName}`;
      process.env.SERVICE_NAME = consumerName;

      @IntegrationEvent({
        type: 'project',
        action: 'progress_updated',
        version: 1,
        data: ProjectProgressUpdatedData,
      })
      class ProjectProgressUpdatedEvent extends BaseEvent<ProjectProgressUpdatedData> {}

      const server = new InMemoryMicroserviceServer();
      let shouldFail = false;
      const observedContexts: Array<ReturnType<typeof RequestContext.current>> =
        [];

      @Controller()
      class CascadingConsumer {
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
        ): Promise<void> {
          observedContexts.push(RequestContext.current());
          const conn = app.get<Connection>(getDatabaseConnectionToken());
          await conn.db!.collection(progressCollectionName).insertOne(
            {
              _id: event.data.taskId as any,
              projectId: event.data.projectId,
            },
            { session: this.uow.currentSession() },
          );
          this.eventBus.publish(
            new ProjectProgressUpdatedEvent({
              projectId: event.data.projectId,
              lastTaskId: event.data.taskId,
            }),
          );
          if (shouldFail) {
            throw new Error('simulated-handler-crash');
          }
        }
      }

      @Module({
        imports: [
          CqrsModule.forRoot(),
          DatabaseModule.forRoot({ uri: mongoUri }),
          EventPublishModule.forRoot({
            relay: { intervalMs: 60_000 },
          }),
          EventPublishModule.forFeature([ProjectProgressUpdatedEvent]),
          EventConsumeModule.forRoot(),
        ],
        controllers: [CascadingConsumer],
      })
      class CascadeApp {}

      const app = await NestFactory.create(CascadeApp, {
        logger: false,
        abortOnError: false,
      });
      const ms = app.connectMicroservice(
        { strategy: server },
        { deferInitialization: true },
      );
      ms.useGlobalFilters(new PassthroughRpcFilter());
      await app.startAllMicroservices();

      try {
        const connection = app.get<Connection>(getDatabaseConnectionToken());
        const inbox = connection.db!.collection<InboxRecord>(INBOX_COLLECTION);
        const outbox =
          connection.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);
        const progress = connection.db!.collection(progressCollectionName);
        await connection.db!.createCollection(progressCollectionName);

        // 1. Handler failure rolls back business write, inbox row, AND outbox row
        const failedTaskId = randomUUID();
        const failedProjectId = randomUUID();
        const failedEnvelope = makeTaskCompletedEnvelope({
          correlationId: 'corr-rollback-1',
          actor: { type: 'user', id: 'user-initiator-1' },
          data: { taskId: failedTaskId, projectId: failedProjectId },
        });

        shouldFail = true;
        await expect(
          server.dispatchEvent('task.completed', failedEnvelope),
        ).rejects.toThrow('simulated-handler-crash');

        expect(
          await progress.countDocuments({ _id: failedTaskId as any }),
        ).toBe(0);
        expect(
          await inbox.countDocuments({
            _id: `${consumerName}:${failedEnvelope.id}`,
          }),
        ).toBe(0);
        expect(
          await outbox.countDocuments({ source: consumerName }),
        ).toBe(0);

        // 2. Retry of the same event now succeeds (inbox was rolled back)
        //    and propagates correlationId + causationId into RequestContext & outbox event
        shouldFail = false;
        await server.dispatchEvent('task.completed', failedEnvelope);

        expect(observedContexts).toHaveLength(2);
        expect(observedContexts[1]).toEqual({
          requestId: 'corr-rollback-1',
          causationId: failedEnvelope.id,
          actor: { type: 'user', id: 'user-initiator-1' },
        });

        expect(
          await progress.countDocuments({ _id: failedTaskId as any }),
        ).toBe(1);
        expect(
          await inbox.countDocuments({
            _id: `${consumerName}:${failedEnvelope.id}`,
          }),
        ).toBe(1);

        const outboxRows = await outbox
          .find({ source: consumerName })
          .toArray();
        expect(outboxRows).toHaveLength(1);
        expect(outboxRows[0].routingKey).toBe('project.progress_updated');
        expect(outboxRows[0].envelope.correlationId).toBe('corr-rollback-1');
        expect(outboxRows[0].envelope.causationId).toBe(failedEnvelope.id);
        expect(outboxRows[0].envelope.actor).toEqual({
          type: 'user',
          id: 'user-initiator-1',
        });
        expect(outboxRows[0].envelope.data).toEqual({
          projectId: failedProjectId,
          lastTaskId: failedTaskId,
        });
      } finally {
        await app.close();
      }
    },
    45_000,
  );

  it(
    'supports custom inboxTtlSeconds and isolates inbox keys across distinct SERVICE_NAME consumers',
    async () => {
      const customDbUri = withDatabaseName(
        mongoHandle!.uri,
        `events_consume_custom_${randomUUID().slice(0, 8)}`,
      );
      const customTtl = 7_200;

      const makeApp = async (serviceName: string) => {
        process.env.SERVICE_NAME = serviceName;
        const server = new InMemoryMicroserviceServer();
        const handled: string[] = [];

        @Controller()
        class ServiceConsumer {
          @ConsumedEvent({
            type: 'task',
            action: 'completed',
            version: 1,
            data: TaskCompletedData,
          })
          async handle(
            @Payload() event: ConsumedEnvelope<TaskCompletedData>,
          ): Promise<void> {
            handled.push(event.id);
          }
        }

        @Module({
          imports: [
            DatabaseModule.forRoot({ uri: customDbUri }),
            EventConsumeModule.forRoot({ inboxTtlSeconds: customTtl }),
          ],
          controllers: [ServiceConsumer],
        })
        class ServiceApp {}

        const app = await NestFactory.create(ServiceApp, {
          logger: false,
          abortOnError: false,
        });
        app.connectMicroservice({ strategy: server });
        await app.startAllMicroservices();
        return { app, server, handled };
      };

      const svcA = await makeApp('svc-alpha');
      const svcB = await makeApp('svc-beta');

      try {
        const connection = svcA.app.get<Connection>(
          getDatabaseConnectionToken(),
        );
        const inbox = connection.db!.collection<InboxRecord>(INBOX_COLLECTION);
        const indexes = await inbox.indexes();
        const ttlIndex = indexes.find((idx) => idx.key.processedAt === 1);
        expect(ttlIndex?.expireAfterSeconds).toBe(customTtl);

        const sharedEnvelope = makeTaskCompletedEnvelope();
        await svcA.server.dispatchEvent('task.completed', sharedEnvelope);
        await svcB.server.dispatchEvent('task.completed', sharedEnvelope);

        expect(svcA.handled).toEqual([sharedEnvelope.id]);
        expect(svcB.handled).toEqual([sharedEnvelope.id]);
        expect(
          await inbox.countDocuments({ eventId: sharedEnvelope.id as string }),
        ).toBe(2);
      } finally {
        await svcB.app.close();
        await svcA.app.close();
      }
    },
    45_000,
  );
});

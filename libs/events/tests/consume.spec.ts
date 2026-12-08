import 'reflect-metadata';
import { randomUUID } from 'node:crypto';
import {
  Catch,
  Controller,
  Module,
  UseGuards,
  type CanActivate,
} from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import {
  EventPattern,
  Payload,
  Server,
  type CustomTransportStrategy,
  type RpcExceptionFilter,
} from '@nestjs/microservices';
import { IsUUID } from 'class-validator';
import { lastValueFrom, isObservable, of, throwError } from 'rxjs';
import type { ClientSession } from 'mongoose';
import {
  findApprovalBlockIssues,
  RequestContext,
} from '@lib-infrastructure/core';
import {
  getDatabaseConnectionToken,
  UnitOfWork,
} from '@lib-infrastructure/database';
import {
  ANY_EVENT_PATTERN,
  AnyEvent,
  isNonRetryableError,
  NonRetryableError,
} from '@lib-infrastructure/rabbitmq';
import {
  ConsumedAnyEvent,
  ConsumedEvent,
  EventConsumeModule,
  INBOX_COLLECTION,
  INBOX_TTL_SECONDS,
  type ApprovalBlock,
  type ConsumedEnvelope,
  type InboxRecord,
} from '../src';
import { FakeUnitOfWork } from './test-doubles';

class TaskCompletedData {
  @IsUUID('4')
  taskId!: string;

  @IsUUID('4')
  projectId!: string;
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

class TransactionalFakeUnitOfWork extends FakeUnitOfWork {
  runCount = 0;
  commitCount = 0;
  rollbackCount = 0;

  constructor(private readonly onRollback?: (session: ClientSession) => void) {
    super();
  }

  override async run<T>(fn: () => Promise<T>): Promise<T> {
    if (this.inTransaction()) {
      return fn();
    }
    this.runCount++;
    let capturedSession: ClientSession | undefined;
    try {
      const value = await super.run(async () => {
        capturedSession = this.currentSession();
        return fn();
      });
      this.commitCount++;
      return value;
    } catch (error) {
      this.rollbackCount++;
      if (capturedSession) {
        this.onRollback?.(capturedSession);
      }
      throw error;
    }
  }
}

class InMemoryInboxCollection {
  readonly docs: InboxRecord[] = [];
  readonly staged = new Map<ClientSession, InboxRecord[]>();
  readonly insertedSessions: Array<ClientSession | undefined> = [];
  readonly createdIndexes: Array<{
    spec: Record<string, number>;
    options?: Record<string, unknown>;
  }> = [];
  transientFailuresRemaining = 0;

  async createIndex(
    spec: Record<string, number>,
    options?: Record<string, unknown>,
  ): Promise<string> {
    this.createdIndexes.push({ spec, options });
    return String(options?.name ?? Object.keys(spec).join('_'));
  }

  async insertOne(
    doc: InboxRecord,
    options?: { session?: ClientSession },
  ): Promise<{ insertedId: string }> {
    if (this.transientFailuresRemaining > 0) {
      this.transientFailuresRemaining--;
      const err = Object.assign(new Error('WriteConflict'), {
        code: 112,
        codeName: 'WriteConflict',
        errorLabels: ['TransientTransactionError'],
      });
      throw err;
    }

    if (this.docs.some((existing) => existing._id === doc._id)) {
      const err = Object.assign(
        new Error(`E11000 duplicate key error: ${doc._id}`),
        { code: 11000, codeName: 'DuplicateKey' },
      );
      throw err;
    }

    this.insertedSessions.push(options?.session);
    const copy = { ...doc };
    this.docs.push(copy);
    if (options?.session) {
      const list = this.staged.get(options.session) ?? [];
      list.push(copy);
      this.staged.set(options.session, list);
    }
    return { insertedId: doc._id };
  }

  rollbackSession(session: ClientSession): void {
    const list = this.staged.get(session);
    if (!list) return;
    for (const stagedDoc of list) {
      const idx = this.docs.indexOf(stagedDoc);
      if (idx !== -1) this.docs.splice(idx, 1);
    }
    this.staged.delete(session);
  }
}

function createFakeInboxConnection(inbox: InMemoryInboxCollection) {
  return {
    db: {
      collection: (name: string) => {
        if (name !== INBOX_COLLECTION) {
          throw new Error(`Unexpected collection requested: ${name}`);
        }
        return inbox;
      },
    },
  };
}

function makeEnvelope(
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
    actor: { type: 'user', id: 'user-default' },
    data: {
      taskId: randomUUID(),
      projectId: randomUUID(),
    },
    ...overrides,
  };
}

async function bootApp(moduleClass: any) {
  return NestFactory.create(moduleClass, {
    logger: false,
    abortOnError: false,
  });
}

describe('NonRetryableError (re-exported from @lib-infrastructure/rabbitmq)', () => {
  it('constructs with reason, cause, name, and nonRetryable flag', () => {
    const cause = new Error('root cause');
    const err = new NonRetryableError('invalid-data', { cause });

    expect(err).toBeInstanceOf(Error);
    expect(err).toBeInstanceOf(NonRetryableError);
    expect(err.name).toBe('NonRetryableError');
    expect(err.reason).toBe('invalid-data');
    expect(err.message).toBe('invalid-data');
    expect(err.nonRetryable).toBe(true);
    expect(err.cause).toBe(cause);
    expect(isNonRetryableError(err)).toBe(true);
  });

  it('recognizes duck-typed nonRetryable errors and rejects normal errors/non-objects', () => {
    expect(isNonRetryableError({ nonRetryable: true })).toBe(true);
    expect(isNonRetryableError({ nonRetryable: false })).toBe(false);
    expect(isNonRetryableError(new Error('transient'))).toBe(false);
    expect(isNonRetryableError(null)).toBe(false);
    expect(isNonRetryableError(undefined)).toBe(false);
    expect(isNonRetryableError('non-retryable')).toBe(false);
  });
});

describe('EventConsumeModule & @ConsumedEvent (unit)', () => {
  const originalServiceName = process.env.SERVICE_NAME;

  beforeEach(() => {
    process.env.SERVICE_NAME = 'w-analytics-service';
  });

  afterAll(() => {
    if (originalServiceName === undefined) {
      delete process.env.SERVICE_NAME;
    } else {
      process.env.SERVICE_NAME = originalServiceName;
    }
  });

  it('exports INBOX_COLLECTION and 30-day INBOX_TTL_SECONDS constants', () => {
    expect(INBOX_COLLECTION).toBe('event_inbox');
    expect(INBOX_TTL_SECONDS).toBe(30 * 24 * 60 * 60);
  });

  it('rejects invalid inboxTtlSeconds options', () => {
    expect(() => EventConsumeModule.forRoot({ inboxTtlSeconds: 0 })).toThrow(
      /inboxTtlSeconds/,
    );
    expect(() =>
      EventConsumeModule.forRoot({ inboxTtlSeconds: -10 }),
    ).toThrow(/inboxTtlSeconds/);
    expect(() =>
      EventConsumeModule.forRoot({ inboxTtlSeconds: 1.5 }),
    ).toThrow(/inboxTtlSeconds/);
  });

  describe('boot validation', () => {
    it('fails at boot when @ConsumedEvent is used without importing EventConsumeModule', async () => {
      @Controller()
      class OrphanConsumer {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async handle(@Payload() _event: ConsumedEnvelope<TaskCompletedData>) {}
      }

      @Module({
        controllers: [OrphanConsumer],
      })
      class MissingModuleApp {}

      await expect(bootApp(MissingModuleApp)).rejects.toThrow(
        /EventConsume|UnknownDependencies/i,
      );
    });

    it('fails at boot when SERVICE_NAME is missing or blank', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );

      @Controller()
      class ValidConsumer {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async handle(@Payload() _event: ConsumedEnvelope<TaskCompletedData>) {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [ValidConsumer],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class App {}

      delete process.env.SERVICE_NAME;
      await expect(bootApp(App)).rejects.toThrow(/SERVICE_NAME/);

      process.env.SERVICE_NAME = '   ';
      await expect(bootApp(App)).rejects.toThrow(/SERVICE_NAME/);
    });

    it.each([
      null,
      undefined,
      'TaskCompletedData',
      42,
      {},
      () => ({}),
      Object,
      String,
      Array,
      Date,
    ])('fails at boot when data is not a concrete class: %p', async (badData) => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );

      @Controller()
      class BadDataConsumer {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: badData as any,
        })
        async handle(@Payload() _event: ConsumedEnvelope<any>) {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [BadDataConsumer],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class BadDataApp {}

      await expect(bootApp(BadDataApp)).rejects.toThrow(/data|class/i);
    });

    it.each([
      { type: 'Task', action: 'completed', version: 1 },
      { type: 'task', action: 'done-now', version: 1 },
      { type: '', action: 'completed', version: 1 },
      { type: 'task', action: 'completed', version: 0 },
      { type: 'task', action: 'completed', version: -1 },
      { type: 'task', action: 'completed', version: 1.5 },
    ])(
      'fails at boot on invalid @ConsumedEvent metadata %p',
      async ({ type, action, version }) => {
        const inbox = new InMemoryInboxCollection();
        const uow = new TransactionalFakeUnitOfWork((s) =>
          inbox.rollbackSession(s),
        );

        @Controller()
        class BadMetaConsumer {
          @ConsumedEvent({
            type,
            action,
            version,
            data: TaskCompletedData,
          })
          async handle(
            @Payload() _event: ConsumedEnvelope<TaskCompletedData>,
          ) {}
        }

        @Module({
          imports: [EventConsumeModule.forRoot()],
          controllers: [BadMetaConsumer],
          providers: [
            {
              provide: getDatabaseConnectionToken(),
              useValue: createFakeInboxConnection(inbox),
            },
            { provide: UnitOfWork, useValue: uow },
          ],
        })
        class BadMetaApp {}

        await expect(bootApp(BadMetaApp)).rejects.toThrow(/Invalid/i);
      },
    );

    it('creates TTL index on processedAt at boot with default and custom TTL', async () => {
      const inboxDefault = new InMemoryInboxCollection();
      const uowDefault = new TransactionalFakeUnitOfWork();

      @Module({
        imports: [EventConsumeModule.forRoot()],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inboxDefault),
          },
          { provide: UnitOfWork, useValue: uowDefault },
        ],
      })
      class DefaultTtlApp {}

      const app1 = await bootApp(DefaultTtlApp);
      await app1.init();
      await app1.close();

      expect(inboxDefault.createdIndexes).toContainEqual({
        spec: { processedAt: 1 },
        options: expect.objectContaining({
          expireAfterSeconds: INBOX_TTL_SECONDS,
        }),
      });

      const inboxCustom = new InMemoryInboxCollection();
      const uowCustom = new TransactionalFakeUnitOfWork();

      @Module({
        imports: [EventConsumeModule.forRoot({ inboxTtlSeconds: 3600 })],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inboxCustom),
          },
          { provide: UnitOfWork, useValue: uowCustom },
        ],
      })
      class CustomTtlApp {}

      const app2 = await bootApp(CustomTtlApp);
      await app2.init();
      await app2.close();

      expect(inboxCustom.createdIndexes).toContainEqual({
        spec: { processedAt: 1 },
        options: expect.objectContaining({
          expireAfterSeconds: 3600,
        }),
      });
    });

    it('fails at boot when an inherited @ConsumedEvent has invalid data or version', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );

      class InvalidDataBaseController {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: Object as any,
        })
        async handle(@Payload() _event: ConsumedEnvelope<any>) {}
      }

      @Controller()
      class DerivedInvalidDataController extends InvalidDataBaseController {}

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [DerivedInvalidDataController],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class DerivedInvalidDataApp {}

      await expect(bootApp(DerivedInvalidDataApp)).rejects.toThrow(
        /data|class/i,
      );

      class InvalidVersionBaseController {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 0,
          data: TaskCompletedData,
        })
        async handle(@Payload() _event: ConsumedEnvelope<TaskCompletedData>) {}
      }

      @Controller()
      class DerivedInvalidVersionController extends InvalidVersionBaseController {}

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [DerivedInvalidVersionController],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class DerivedInvalidVersionApp {}

      await expect(bootApp(DerivedInvalidVersionApp)).rejects.toThrow(
        /version|Invalid/i,
      );
    });

    it('supports valid inherited @ConsumedEvent handlers and respects valid overrides of invalid base handlers', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );
      const server = new InMemoryMicroserviceServer();
      const received: ConsumedEnvelope<TaskCompletedData>[] = [];

      class ValidBaseController {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async handle(@Payload() event: ConsumedEnvelope<TaskCompletedData>) {
          received.push(event);
        }
      }

      @Controller()
      class DerivedValidController extends ValidBaseController {}

      class InvalidBaseOverridden {
        @ConsumedEvent({
          type: 'task',
          action: 'reopened',
          version: 0,
          data: Object as any,
        })
        async handle(@Payload() _event: ConsumedEnvelope<any>) {}
      }

      @Controller()
      class DerivedOverrideController extends InvalidBaseOverridden {
        @ConsumedEvent({
          type: 'task',
          action: 'reopened',
          version: 1,
          data: TaskCompletedData,
        })
        override async handle(
          @Payload() event: ConsumedEnvelope<TaskCompletedData>,
        ) {
          received.push(event);
        }
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [DerivedValidController, DerivedOverrideController],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class InheritedValidApp {}

      const app = await bootApp(InheritedValidApp);
      const ms = app.connectMicroservice(
        { strategy: server },
        { deferInitialization: true },
      );
      ms.useGlobalFilters(new PassthroughRpcFilter());
      await app.startAllMicroservices();
      try {
        await server.dispatchEvent('task.completed', makeEnvelope());
        expect(received).toHaveLength(1);
        expect(received[0].data).toBeInstanceOf(TaskCompletedData);
        expect(inbox.docs).toHaveLength(1);
      } finally {
        await app.close();
      }
    });

    it('fails at boot when DatabaseModule / connection or UnitOfWork is missing, or connectionName is unknown, or TTL index creation fails', async () => {
      @Controller()
      class Consumer {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async handle(@Payload() _event: ConsumedEnvelope<TaskCompletedData>) {}
      }

      // 1. Missing DatabaseModule (neither connection nor UoW)
      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [Consumer],
      })
      class MissingDbApp {}

      await expect(bootApp(MissingDbApp)).rejects.toThrow(
        /Database|connection|UnitOfWork/i,
      );

      // 2. Unknown connectionName (even when default connection + UoW exist)
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork();

      @Module({
        imports: [EventConsumeModule.forRoot({ connectionName: 'ghost' })],
        controllers: [Consumer],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class UnknownConnApp {}

      await expect(bootApp(UnknownConnApp)).rejects.toThrow(
        /ghost|Database|connection/i,
      );

      // 3. Connection exists but UnitOfWork is missing
      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [Consumer],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
        ],
      })
      class MissingUowApp {}

      await expect(bootApp(MissingUowApp)).rejects.toThrow(/UnitOfWork/i);

      // 4. createIndex fails during boot
      const failingInbox = new InMemoryInboxCollection();
      failingInbox.createIndex = async () => {
        throw new Error('index-build-denied');
      };

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [Consumer],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(failingInbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class FailingIndexApp {}

      await expect(bootApp(FailingIndexApp)).rejects.toThrow(
        /index-build-denied/,
      );
    });
  });

  describe('consume pipeline', () => {
    async function createConsumerApp(options?: {
      onHandle?: (event: ConsumedEnvelope<TaskCompletedData>) => Promise<void> | void;
      guard?: CanActivate;
    }) {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );
      const server = new InMemoryMicroserviceServer();
      const handled: Array<{
        event: ConsumedEnvelope<TaskCompletedData>;
        ctx: ReturnType<typeof RequestContext.current>;
        inTx: boolean;
      }> = [];
      const plainHandled: unknown[] = [];

      const guardObj: CanActivate = options?.guard ?? {
        canActivate: () => true,
      };

      @Controller()
      class TestConsumer {
        @UseGuards(guardObj)
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async handle(
          @Payload() event: ConsumedEnvelope<TaskCompletedData>,
        ): Promise<void> {
          handled.push({
            event,
            ctx: RequestContext.current(),
            inTx: uow.inTransaction(),
          });
          await options?.onHandle?.(event);
        }

        @EventPattern('legacy.ping')
        async handlePlain(@Payload() payload: unknown): Promise<void> {
          plainHandled.push(payload);
        }
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [TestConsumer],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class TestApp {}

      const app = await bootApp(TestApp);
      const ms = app.connectMicroservice(
        { strategy: server },
        { deferInitialization: true },
      );
      ms.useGlobalFilters(new PassthroughRpcFilter());
      await app.startAllMicroservices();

      return { app, server, inbox, uow, handled, plainHandled };
    }

    it('validates data into class instance, propagates RequestContext, inserts inbox row in tx, and invokes handler', async () => {
      const { app, server, inbox, uow, handled } = await createConsumerApp();
      try {
        const taskId = randomUUID();
        const projectId = randomUUID();
        const raw = makeEnvelope({
          actor: { type: 'user', id: 'user-orig-1' },
          activity: {
            target: { type: 'task', id: taskId, label: 'Close ticket' },
            scope: { projectId, label: 'Alpha' },
          },
          data: {
            taskId,
            projectId,
            completedBy: 'user-extra',
            completedAt: '2026-12-06T00:00:00.000Z',
          },
        });

        await server.dispatchEvent('task.completed', raw);

        expect(handled).toHaveLength(1);
        const call = handled[0];
        expect(call.inTx).toBe(true);
        expect(call.ctx).toEqual({
          requestId: raw.correlationId,
          causationId: raw.id,
          actor: { type: 'user', id: 'user-orig-1' },
        });
        expect(call.event.id).toBe(raw.id);
        expect(call.event.type).toBe('task');
        expect(call.event.action).toBe('completed');
        expect(call.event.version).toBe(1);
        expect(call.event.source).toBe('w-resource-management');
        expect(call.event.correlationId).toBe(raw.correlationId);
        expect(call.event.actor).toEqual({ type: 'user', id: 'user-orig-1' });
        expect(call.event.activity).toEqual({
          target: { type: 'task', id: taskId, label: 'Close ticket' },
          scope: { projectId, label: 'Alpha' },
        });
        expect(call.event.data).toBeInstanceOf(TaskCompletedData);
        expect(call.event.data.taskId).toBe(taskId);
        expect(call.event.data.projectId).toBe(projectId);
        // Extra publisher fields must be stripped (whitelist: true, forbidNonWhitelisted: false)
        expect(Object.hasOwn(call.event.data, 'completedBy')).toBe(false);
        expect(Object.hasOwn(call.event.data, 'completedAt')).toBe(false);

        expect(inbox.docs).toHaveLength(1);
        expect(inbox.docs[0]).toEqual({
          _id: `w-analytics-service:${raw.id}`,
          consumer: 'w-analytics-service',
          eventId: raw.id,
          routingKey: 'task.completed',
          version: 1,
          source: 'w-resource-management',
          processedAt: expect.any(Date),
        });
        expect(inbox.insertedSessions[0]).toBeDefined();
        expect(uow.commitCount).toBe(1);
      } finally {
        await app.close();
      }
    });

    it('throws NonRetryableError("unsupported-version") on version mismatch without opening a transaction', async () => {
      const { app, server, inbox, uow, handled } = await createConsumerApp();
      try {
        const raw = makeEnvelope({ version: 2 });

        let caught: unknown;
        try {
          await server.dispatchEvent('task.completed', raw);
        } catch (err) {
          caught = err;
        }
        expect(caught).toBeInstanceOf(NonRetryableError);
        expect((caught as NonRetryableError).reason).toBe(
          'unsupported-version',
        );
        expect(isNonRetryableError(caught)).toBe(true);

        expect(handled).toHaveLength(0);
        expect(inbox.docs).toHaveLength(0);
        expect(uow.runCount).toBe(0);
      } finally {
        await app.close();
      }
    });

    it('throws NonRetryableError("invalid-data") when data fails class-validator without opening a transaction', async () => {
      const { app, server, inbox, uow, handled } = await createConsumerApp();
      try {
        const badUuid = makeEnvelope({
          data: { taskId: 'not-a-uuid', projectId: randomUUID() },
        });
        const nonObject = makeEnvelope({ data: null });
        const missingActor = makeEnvelope({ actor: undefined });
        const badActor = makeEnvelope({ actor: { type: 'bot', id: 'b-1' } });
        const badActivity = makeEnvelope({
          activity: { target: { type: 'task', id: 't-1', label: '' } },
        });

        for (const bad of [
          badUuid,
          nonObject,
          missingActor,
          badActor,
          badActivity,
        ]) {
          let caught: unknown;
          try {
            await server.dispatchEvent('task.completed', bad);
          } catch (err) {
            caught = err;
          }
          expect(caught).toBeInstanceOf(NonRetryableError);
          expect((caught as NonRetryableError).reason).toBe('invalid-data');
          expect(isNonRetryableError(caught)).toBe(true);
        }

        expect(handled).toHaveLength(0);
        expect(inbox.docs).toHaveLength(0);
        expect(uow.runCount).toBe(0);
      } finally {
        await app.close();
      }
    });

    it('delivers envelopes with malformed approval blocks to @ConsumedEvent handlers unchanged so unrelated consumers are unaffected', async () => {
      const { app, server, inbox, handled } = await createConsumerApp();
      try {
        const badReassign = makeEnvelope({
          approval: { intent: 'reassign', approvers: ['pm-1'] },
        });
        const badNull = makeEnvelope({
          approval: null,
        });

        await server.dispatchEvent('task.completed', badReassign);
        await server.dispatchEvent('task.completed', badNull);

        expect(handled).toHaveLength(2);
        expect(handled[0].event.approval).toEqual({
          intent: 'reassign',
          approvers: ['pm-1'],
        });
        expect(handled[1].event.approval).toBeNull();
        expect(inbox.docs).toHaveLength(2);
      } finally {
        await app.close();
      }
    });

    it('deduplicates repeated envelopes: rolls back transaction, skips handler, and returns success', async () => {
      const { app, server, inbox, uow, handled } = await createConsumerApp();
      try {
        const raw = makeEnvelope();

        await server.dispatchEvent('task.completed', raw);
        await expect(
          server.dispatchEvent('task.completed', raw),
        ).resolves.toBeUndefined();

        expect(handled).toHaveLength(1);
        expect(inbox.docs).toHaveLength(1);
        expect(uow.commitCount).toBe(1);
        expect(uow.rollbackCount).toBe(1);
      } finally {
        await app.close();
      }
    });

    it('retries transient write conflict on inbox insert via UoW and deduplicates on retry', async () => {
      const { app, server, inbox, uow, handled } = await createConsumerApp();
      try {
        const raw = makeEnvelope();
        // First delivery commits normally
        await server.dispatchEvent('task.completed', raw);
        // Second delivery hits 1 transient WriteConflict before seeing duplicate key
        inbox.transientFailuresRemaining = 1;

        await expect(
          server.dispatchEvent('task.completed', raw),
        ).resolves.toBeUndefined();

        expect(handled).toHaveLength(1);
        expect(inbox.docs).toHaveLength(1);
        expect(uow.rollbackCount).toBe(1);
      } finally {
        await app.close();
      }
    });

    it('rolls back inbox row and propagates handler error verbatim', async () => {
      const boom = new Error('transient-db-failure');
      const { app, server, inbox, uow, handled } = await createConsumerApp({
        onHandle: async () => {
          throw boom;
        },
      });
      try {
        const raw = makeEnvelope();

        await expect(
          server.dispatchEvent('task.completed', raw),
        ).rejects.toBe(boom);

        expect(handled).toHaveLength(1);
        expect(inbox.docs).toHaveLength(0);
        expect(uow.rollbackCount).toBe(1);
      } finally {
        await app.close();
      }
    });

    it('does NOT swallow a duplicate key error thrown by the handler on a business collection', async () => {
      const businessDup = Object.assign(new Error('E11000 business dup'), {
        code: 11000,
        codeName: 'DuplicateKey',
      });
      const { app, server, inbox, uow } = await createConsumerApp({
        onHandle: async () => {
          throw businessDup;
        },
      });
      try {
        const raw = makeEnvelope();

        await expect(
          server.dispatchEvent('task.completed', raw),
        ).rejects.toBe(businessDup);

        expect(inbox.docs).toHaveLength(0);
        expect(uow.rollbackCount).toBe(1);
      } finally {
        await app.close();
      }
    });

    it('runs through the full Nest microservice pipeline (guards execute before interceptor)', async () => {
      let guardCalled = false;
      const { app, server, inbox, handled } = await createConsumerApp({
        guard: {
          canActivate: () => {
            guardCalled = true;
            return false;
          },
        },
      });
      try {
        const raw = makeEnvelope();
        await expect(
          server.dispatchEvent('task.completed', raw),
        ).rejects.toThrow();

        expect(guardCalled).toBe(true);
        expect(handled).toHaveLength(0);
        expect(inbox.docs).toHaveLength(0);
      } finally {
        await app.close();
      }
    });

    it('keeps plain @EventPattern handlers working unchanged without inbox or UoW', async () => {
      const { app, server, inbox, uow, plainHandled } =
        await createConsumerApp();
      try {
        await server.dispatchEvent('legacy.ping', { hello: 'world' });
        await server.dispatchEvent('legacy.ping', { hello: 'world' });

        expect(plainHandled).toEqual([{ hello: 'world' }, { hello: 'world' }]);
        expect(inbox.docs).toHaveLength(0);
        expect(uow.runCount).toBe(0);
      } finally {
        await app.close();
      }
    });

    it('propagates handler-thrown NonRetryableError untouched and rolls back inbox', async () => {
      const businessNonRetryable = new NonRetryableError('domain-rejected');
      const { app, server, inbox, uow } = await createConsumerApp({
        onHandle: async () => {
          throw businessNonRetryable;
        },
      });
      try {
        const raw = makeEnvelope();
        await expect(
          server.dispatchEvent('task.completed', raw),
        ).rejects.toBe(businessNonRetryable);

        expect(inbox.docs).toHaveLength(0);
        expect(uow.rollbackCount).toBe(1);
      } finally {
        await app.close();
      }
    });

    it('supports @ConsumedEvent controllers declared in nested feature modules', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );
      const server = new InMemoryMicroserviceServer();
      const received: ConsumedEnvelope<TaskCompletedData>[] = [];

      @Controller()
      class FeatureConsumer {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async handle(
          @Payload() event: ConsumedEnvelope<TaskCompletedData>,
        ): Promise<void> {
          received.push(event);
        }
      }

      @Module({
        controllers: [FeatureConsumer],
      })
      class NestedFeatureModule {}

      @Module({
        imports: [EventConsumeModule.forRoot(), NestedFeatureModule],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class RootApp {}

      const app = await bootApp(RootApp);
      app.connectMicroservice({ strategy: server });
      await app.startAllMicroservices();
      try {
        const raw = makeEnvelope();
        await server.dispatchEvent('task.completed', raw);
        expect(received).toHaveLength(1);
        expect(received[0].data).toBeInstanceOf(TaskCompletedData);
        expect(inbox.docs).toHaveLength(1);
      } finally {
        await app.close();
      }
    });
  });

  describe('@ConsumedAnyEvent() boot checks & pipeline', () => {
    it('fails at boot when @ConsumedAnyEvent() is used without EventConsumeModule', async () => {
      @Controller()
      class OrphanAnyConsumer {
        @ConsumedAnyEvent()
        async handle(
          @Payload() _event: ConsumedEnvelope<Record<string, unknown>>,
        ) {}
      }

      @Module({ controllers: [OrphanAnyConsumer] })
      class MissingModuleAnyApp {}

      await expect(bootApp(MissingModuleAnyApp)).rejects.toThrow(
        /EventConsume|UnknownDependencies/i,
      );
    });

    it('fails at boot when more than one @ConsumedAnyEvent() exists in the service', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );

      @Controller()
      class TwoInSameController {
        @ConsumedAnyEvent()
        async first() {}

        @ConsumedAnyEvent()
        async second() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [TwoInSameController],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class DupSameCtrlApp {}

      await expect(bootApp(DupSameCtrlApp)).rejects.toThrow(
        /@ConsumedAnyEvent|catch-all/i,
      );

      @Controller()
      class AnyCtrlA {
        @ConsumedAnyEvent()
        async handle() {}
      }

      @Controller()
      class AnyCtrlB {
        @ConsumedAnyEvent()
        async handle() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [AnyCtrlA, AnyCtrlB],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class DupCrossCtrlApp {}

      await expect(bootApp(DupCrossCtrlApp)).rejects.toThrow(
        /@ConsumedAnyEvent|catch-all/i,
      );
    });

    it('fails at boot when @ConsumedAnyEvent() is combined with @AnyEvent() (same method, same controller, or separate controllers)', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );
      const dbProviders = [
        {
          provide: getDatabaseConnectionToken(),
          useValue: createFakeInboxConnection(inbox),
        },
        { provide: UnitOfWork, useValue: uow },
      ];

      @Controller()
      class SameMethodMixed {
        @AnyEvent()
        @ConsumedAnyEvent()
        async handle() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [SameMethodMixed],
        providers: dbProviders,
      })
      class SameMethodApp {}

      await expect(bootApp(SameMethodApp)).rejects.toThrow(/@AnyEvent/i);

      @Controller()
      class SameCtrlMixed {
        @ConsumedAnyEvent()
        async handleConsumed() {}

        @AnyEvent()
        async handleRaw() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [SameCtrlMixed],
        providers: dbProviders,
      })
      class SameCtrlApp {}

      await expect(bootApp(SameCtrlApp)).rejects.toThrow(/@AnyEvent/i);

      @Controller()
      class RawAnyCtrl {
        @AnyEvent()
        async handleRaw() {}
      }

      @Controller()
      class ConsumedAnyCtrl {
        @ConsumedAnyEvent()
        async handleConsumed() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [RawAnyCtrl, ConsumedAnyCtrl],
        providers: dbProviders,
      })
      class CrossCtrlMixedApp {}

      await expect(bootApp(CrossCtrlMixedApp)).rejects.toThrow(/@AnyEvent/i);
    });

    it('fails at boot when @ConsumedAnyEvent() is combined on the same method with @ConsumedEvent or @EventPattern', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );
      const dbProviders = [
        {
          provide: getDatabaseConnectionToken(),
          useValue: createFakeInboxConnection(inbox),
        },
        { provide: UnitOfWork, useValue: uow },
      ];

      @Controller()
      class MixedWithConsumedEvent {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        @ConsumedAnyEvent()
        async handle() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [MixedWithConsumedEvent],
        providers: dbProviders,
      })
      class MixedConsumedApp {}

      await expect(bootApp(MixedConsumedApp)).rejects.toThrow(
        /@ConsumedAnyEvent/i,
      );

      @Controller()
      class MixedWithEventPattern {
        @EventPattern('task.assigned')
        @ConsumedAnyEvent()
        async handle() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [MixedWithEventPattern],
        providers: dbProviders,
      })
      class MixedPatternApp {}

      await expect(bootApp(MixedPatternApp)).rejects.toThrow(
        /@ConsumedAnyEvent/i,
      );

      @Controller()
      class ReverseMixedWithEventPattern {
        @ConsumedAnyEvent()
        @EventPattern('task.assigned')
        async handle() {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [ReverseMixedWithEventPattern],
        providers: dbProviders,
      })
      class ReverseMixedPatternApp {}

      await expect(bootApp(ReverseMixedPatternApp)).rejects.toThrow(
        /@ConsumedAnyEvent/i,
      );

      // Separate methods: exact @ConsumedEvent alongside @ConsumedAnyEvent boots cleanly
      @Controller()
      class ExactAndCatchAllController {
        @ConsumedEvent({
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        })
        async onExact(
          @Payload() _event: ConsumedEnvelope<TaskCompletedData>,
        ) {}

        @ConsumedAnyEvent()
        async onAny(
          @Payload() _event: ConsumedEnvelope<Record<string, unknown>>,
        ) {}
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [ExactAndCatchAllController],
        providers: dbProviders,
      })
      class ValidMixedMethodsApp {}

      const validApp = await bootApp(ValidMixedMethodsApp);
      await validApp.close();
    });

    it('runs the full inbox + RequestContext + UoW pipeline with raw data, approval block, dedupe, and rollback', async () => {
      const inbox = new InMemoryInboxCollection();
      const uow = new TransactionalFakeUnitOfWork((s) =>
        inbox.rollbackSession(s),
      );
      const server = new InMemoryMicroserviceServer();
      const handled: Array<{
        event: ConsumedEnvelope<Record<string, unknown>>;
        ctx: ReturnType<typeof RequestContext.current>;
        inTx: boolean;
      }> = [];
      let shouldThrow: Error | undefined;

      @Controller()
      class ApprovalCatchAllConsumer {
        @ConsumedAnyEvent()
        async handle(
          @Payload() event: ConsumedEnvelope<Record<string, unknown>>,
        ): Promise<void> {
          handled.push({
            event,
            ctx: RequestContext.current(),
            inTx: uow.inTransaction(),
          });
          if (shouldThrow) throw shouldThrow;
        }
      }

      @Module({
        imports: [EventConsumeModule.forRoot()],
        controllers: [ApprovalCatchAllConsumer],
        providers: [
          {
            provide: getDatabaseConnectionToken(),
            useValue: createFakeInboxConnection(inbox),
          },
          { provide: UnitOfWork, useValue: uow },
        ],
      })
      class CatchAllApp {}

      const app = await bootApp(CatchAllApp);
      const ms = app.connectMicroservice(
        { strategy: server },
        { deferInitialization: true },
      );
      ms.useGlobalFilters(new PassthroughRpcFilter());
      await app.startAllMicroservices();

      try {
        const approval: ApprovalBlock = {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
          scope: { projectId: 'proj-1', label: 'Apollo' },
          approvers: ['pm-1'],
        };
        const raw = makeEnvelope({
          type: 'timesheet',
          action: 'submitted',
          version: 2,
          actor: { type: 'user', id: 'emp-42' },
          approval,
          data: { arbitraryNested: { a: 1 }, keepExtra: true },
        });

        await server.dispatchEvent(ANY_EVENT_PATTERN, raw);
        expect(handled).toHaveLength(1);
        expect(handled[0].inTx).toBe(true);
        expect(handled[0].ctx).toEqual({
          requestId: raw.correlationId,
          causationId: raw.id,
          actor: { type: 'user', id: 'emp-42' },
        });
        expect(handled[0].event.approval).toEqual(approval);
        expect(handled[0].event.data).toEqual({
          arbitraryNested: { a: 1 },
          keepExtra: true,
        });
        expect(inbox.docs).toHaveLength(1);
        expect(inbox.docs[0]).toEqual({
          _id: `w-analytics-service:${raw.id}`,
          consumer: 'w-analytics-service',
          eventId: raw.id,
          routingKey: 'timesheet.submitted',
          version: 2,
          source: 'w-resource-management',
          processedAt: expect.any(Date),
        });

        // Duplicate delivery -> skipped and rolled back
        await expect(
          server.dispatchEvent(ANY_EVENT_PATTERN, raw),
        ).resolves.toBeUndefined();
        expect(handled).toHaveLength(1);
        expect(inbox.docs).toHaveLength(1);

        // Handler error -> rolls back inbox and propagates error
        shouldThrow = new Error('transient-catch-all-err');
        const failingRaw = makeEnvelope({
          type: 'timesheet',
          action: 'submitted',
          data: { id: 'ts-2' },
        });
        await expect(
          server.dispatchEvent(ANY_EVENT_PATTERN, failingRaw),
        ).rejects.toBe(shouldThrow);
        expect(inbox.docs).toHaveLength(1);
        shouldThrow = undefined;

        // Malformed approval blocks still reach @ConsumedAnyEvent() so the worker
        // can inspect them with findApprovalBlockIssues() itself.
        const badApprovalRaw = makeEnvelope({
          type: 'timesheet',
          action: 'submitted',
          approval: { intent: 'reassign', approvers: ['u-1'] },
          data: { id: 'ts-bad-approval' },
        });
        await server.dispatchEvent(ANY_EVENT_PATTERN, badApprovalRaw);
        expect(handled).toHaveLength(3);
        expect(handled[2].event.approval).toEqual({
          intent: 'reassign',
          approvers: ['u-1'],
        });
        expect(
          findApprovalBlockIssues(handled[2].event.approval).length,
        ).toBeGreaterThan(0);
        expect(inbox.docs).toHaveLength(2);

        const badNullApprovalRaw = makeEnvelope({
          type: 'timesheet',
          action: 'submitted',
          approval: null,
          data: { id: 'ts-null-approval' },
        });
        await server.dispatchEvent(ANY_EVENT_PATTERN, badNullApprovalRaw);
        expect(handled).toHaveLength(4);
        expect(handled[3].event.approval).toBeNull();
        expect(
          findApprovalBlockIssues(handled[3].event.approval).length,
        ).toBeGreaterThan(0);
        expect(inbox.docs).toHaveLength(3);

        // Invalid envelopes -> NonRetryableError('invalid-data'), no UoW opened
        const uowRunsBeforeBad = uow.runCount;
        const badEnvelopes = [
          makeEnvelope({ version: 0 }),
          makeEnvelope({ version: undefined }),
          makeEnvelope({ actor: { type: 'bot', id: 'x' } }),
          makeEnvelope({ data: null }),
          makeEnvelope({ data: ['not-a-record'] }),
        ];
        for (const bad of badEnvelopes) {
          let caught: unknown;
          try {
            await server.dispatchEvent(ANY_EVENT_PATTERN, bad);
          } catch (err) {
            caught = err;
          }
          expect(caught).toBeInstanceOf(NonRetryableError);
          expect((caught as NonRetryableError).reason).toBe('invalid-data');
        }
        expect(uow.runCount).toBe(uowRunsBeforeBad);
      } finally {
        await app.close();
      }
    });
  });
});

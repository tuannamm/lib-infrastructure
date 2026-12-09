import 'reflect-metadata';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus, EventsHandler, type IEventHandler } from '@nestjs/cqrs';
import { IsString, IsNotEmpty } from 'class-validator';
import { RequestContext } from '@lib-infrastructure/core';
import { getDatabaseConnectionToken, UnitOfWork } from '@lib-infrastructure/database';
import {
  BaseEvent,
  EventOutsideTransactionError,
  EventPublishModule,
  EventValidationError,
  IntegrationEvent,
  resetDecoratedIntegrationEvents,
} from '../src';
import {
  createFakeConnection,
  FakeUnitOfWork,
  InMemoryOutboxCollection,
} from './test-doubles';

class TaskCompletedData {
  @IsString()
  @IsNotEmpty()
  taskId!: string;

  @IsString()
  @IsNotEmpty()
  projectId!: string;
}

class LocalPlainEvent {
  constructor(readonly message: string) {}
}

class LocalBaseEvent extends BaseEvent<{ tag: string }> {}

describe('OutboxEventPublisher (CQRS IEventPublisher)', () => {
  const originalServiceName = process.env.SERVICE_NAME;

  beforeEach(() => {
    process.env.SERVICE_NAME = 'w-resource-management';
    resetDecoratedIntegrationEvents();
  });

  afterAll(() => {
    if (originalServiceName === undefined) {
      delete process.env.SERVICE_NAME;
    } else {
      process.env.SERVICE_NAME = originalServiceName;
    }
    resetDecoratedIntegrationEvents();
  });

  async function createHarness() {
    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: TaskCompletedData,
    })
    class TaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

    const received: unknown[] = [];

    @EventsHandler(LocalPlainEvent)
    class LocalPlainHandler implements IEventHandler<LocalPlainEvent> {
      handle(event: LocalPlainEvent) {
        received.push(event);
      }
    }

    @EventsHandler(LocalBaseEvent)
    class LocalBaseHandler implements IEventHandler<LocalBaseEvent> {
      handle(event: LocalBaseEvent) {
        received.push(event);
      }
    }

    @EventsHandler(TaskCompletedEvent)
    class IntegrationLocalHandler implements IEventHandler<TaskCompletedEvent> {
      handle(event: TaskCompletedEvent) {
        received.push(event);
      }
    }

    const collection = new InMemoryOutboxCollection();
    const uow = new FakeUnitOfWork();

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot({ exchange: 'pm.events' }),
        EventPublishModule.forFeature([TaskCompletedEvent]),
      ],
      providers: [
        { provide: getDatabaseConnectionToken(), useValue: createFakeConnection(collection) },
        { provide: UnitOfWork, useValue: uow },
        LocalPlainHandler,
        LocalBaseHandler,
        IntegrationLocalHandler,
      ],
    })
    class TestApp {}

    const app = await NestFactory.create(TestApp, {
      logger: false,
      abortOnError: false,
    });
    await app.init();
    const eventBus = app.get(EventBus);

    return { app, eventBus, uow, collection, received, TaskCompletedEvent };
  }

  it('rejects an invalid envelope before enlistment and allows later valid events', async () => {
    const { app, eventBus, uow, collection, received, TaskCompletedEvent } = await createHarness();
    try {
      const enlist = jest.spyOn(uow, 'beforeCommit');
      await expect(RequestContext.run({ causationId: 'cause' }, () => uow.run(async () => {
        const event = new TaskCompletedEvent({ taskId: 'invalid', projectId: 'project' });
        expect(() => eventBus.publish(event)).toThrow(EventValidationError);
      }))).resolves.toBeUndefined();
      expect(enlist).not.toHaveBeenCalled();
      expect(collection.docs).toHaveLength(0);
      expect(received).toHaveLength(0);
      await uow.run(async () => eventBus.publish(new TaskCompletedEvent({ taskId: 'valid', projectId: 'project' })));
      expect(collection.docs).toHaveLength(1);
      expect(received).toHaveLength(1);
    } finally { await app.close(); }
  });

  it('dispatches unregistered plain and BaseEvent subclasses locally without transaction or outbox', async () => {
    const { app, eventBus, collection, received } = await createHarness();
    try {
      const plain = new LocalPlainEvent('hello');
      const localBase = new LocalBaseEvent({ tag: 'internal' });

      eventBus.publish(plain);
      eventBus.publish(localBase);

      expect(received).toEqual([plain, localBase]);
      expect(collection.docs).toHaveLength(0);
    } finally {
      await app.close();
    }
  });

  it('throws EventOutsideTransactionError synchronously when a registered event is published outside uow.run', async () => {
    const { app, eventBus, collection, received, TaskCompletedEvent } =
      await createHarness();
    try {
      const event = new TaskCompletedEvent({ taskId: 't-1', projectId: 'p-1' });
      expect(() => eventBus.publish(event)).toThrow(
        EventOutsideTransactionError,
      );
      expect(collection.docs).toHaveLength(0);
      expect(received).toHaveLength(0);
    } finally {
      await app.close();
    }
  });

  it('validates event data synchronously with class-validator and rejects invalid or extra fields', async () => {
    const { app, eventBus, uow, collection, received, TaskCompletedEvent } =
      await createHarness();
    try {
      await uow.run(async () => {
        expect(() =>
          eventBus.publish(
            new TaskCompletedEvent({ taskId: '', projectId: 'p-1' }),
          ),
        ).toThrow(EventValidationError);

        expect(() =>
          eventBus.publish(
            new TaskCompletedEvent({
              taskId: 't-1',
              projectId: 'p-1',
              extraField: 'not-allowed',
            } as any),
          ),
        ).toThrow(EventValidationError);
      });

      expect(collection.docs).toHaveLength(0);
      expect(received).toHaveLength(0);
    } finally {
      await app.close();
    }
  });

  it('enlists unawaited eventBus.publish into UnitOfWork beforeCommit: 10 writes -> 10 outbox rows, rollback -> 0, transient retry -> 1, monotonic seq', async () => {
    const { app, eventBus, uow, collection, received, TaskCompletedEvent } =
      await createHarness();
    try {
      // 10 transactions calling eventBus.publish WITHOUT await
      for (let i = 0; i < 10; i++) {
        await uow.run(async () => {
          eventBus.publish(
            new TaskCompletedEvent({ taskId: `t-${i}`, projectId: 'p-batch' }),
          );
        });
      }
      expect(collection.docs).toHaveLength(10);
      expect(received).toHaveLength(10);
      // Every row has a strictly increasing ObjectId seq
      for (let i = 0; i < collection.docs.length; i++) {
        expect(collection.docs[i].seq).toBeDefined();
        if (i > 0) {
          expect(
            collection.docs[i - 1].seq!.toHexString() <
              collection.docs[i].seq!.toHexString(),
          ).toBe(true);
        }
      }

      // Unawaited publish + rollback -> 0 new outbox rows, 0 new local dispatches
      await expect(
        uow.run(async () => {
          eventBus.publish(
            new TaskCompletedEvent({ taskId: 't-rb2', projectId: 'p-rb2' }),
          );
          throw new Error('rollback-unawaited');
        }),
      ).rejects.toThrow('rollback-unawaited');
      expect(collection.docs).toHaveLength(10);
      expect(received).toHaveLength(10);

      // TransientTransactionError retry with unawaited publish -> exactly 1 outbox row & 1 local dispatch
      let failOnce = true;
      await uow.run(async () => {
        eventBus.publish(
          new TaskCompletedEvent({ taskId: 't-retry', projectId: 'p-retry' }),
        );
        if (failOnce) {
          failOnce = false;
          throw Object.assign(new Error('transient'), {
            errorLabels: ['TransientTransactionError'],
          });
        }
      });
      const retryRows = collection.docs.filter(
        (d) => (d.envelope.data as any).taskId === 't-retry',
      );
      expect(retryRows).toHaveLength(1);
      expect(received).toHaveLength(11);
    } finally {
      await app.close();
    }
  });

  it('writes outbox row with current transaction session and dispatches locally only after commit', async () => {
    const { app, eventBus, uow, collection, received, TaskCompletedEvent } =
      await createHarness();
    try {
      const causationId = '22222222-2222-4222-8222-222222222222';
      let capturedSession: unknown;
      let eventDuringTx: unknown;

      await RequestContext.run(
        { requestId: 'req-42', causationId },
        async () => {
          await uow.run(async () => {
            capturedSession = uow.currentSession();
            const ev = new TaskCompletedEvent({ taskId: 't-9', projectId: 'p-9' });
            eventDuringTx = ev;
            await eventBus.publish(ev);
            // Local @EventsHandler must NOT run before transaction commits
            expect(received).toHaveLength(0);
          });
        },
      );

      expect(collection.docs).toHaveLength(1);
      expect(collection.insertedSessions[0]).toBe(capturedSession);

      const row = collection.docs[0];
      expect(row._id).toBe((eventDuringTx as BaseEvent).id);
      expect(row.source).toBe('w-resource-management');
      expect(row.routingKey).toBe('task.completed');
      expect(row.status).toBe('pending');
      expect(row.attempts).toBe(0);
      expect(row.lastError).toBeNull();
      expect(row.lockedBy).toBeNull();
      expect(row.lockedUntil).toBeNull();
      expect(row.publishedAt).toBeNull();
      expect(row.createdAt).toBeInstanceOf(Date);
      expect(row.nextAttemptAt).toBeInstanceOf(Date);
      expect(row.envelope).toEqual({
        id: (eventDuringTx as BaseEvent).id,
        type: 'task',
        action: 'completed',
        version: 1,
        source: 'w-resource-management',
        occurredAt: (eventDuringTx as BaseEvent).occurredAt,
        correlationId: 'req-42',
        causationId,
        actor: { type: 'system', id: 'w-resource-management' },
        data: { taskId: 't-9', projectId: 'p-9' },
      });

      // Local @EventsHandler runs once after commit
      expect(received).toEqual([eventDuringTx]);
    } finally {
      await app.close();
    }
  });

  it('omits causationId from envelope when not present in RequestContext and skips beforeCommit/afterCommit on rollback', async () => {
    const { app, eventBus, uow, collection, received, TaskCompletedEvent } =
      await createHarness();
    try {
      await expect(
        uow.run(async () => {
          eventBus.publish(
            new TaskCompletedEvent({ taskId: 't-rb', projectId: 'p-rb' }),
          );
          throw new Error('boom-after-publish');
        }),
      ).rejects.toThrow('boom-after-publish');

      // Neither outbox insert nor afterCommit must have fired on rollback
      expect(collection.docs).toHaveLength(0);
      expect(received).toHaveLength(0);

      // Commit without RequestContext -> causationId omitted from envelope
      await uow.run(async () => {
        eventBus.publish(
          new TaskCompletedEvent({ taskId: 't-no-ctx', projectId: 'p-no-ctx' }),
        );
      });
      expect(collection.docs).toHaveLength(1);
      expect(Object.hasOwn(collection.docs[0].envelope, 'causationId')).toBe(false);
    } finally {
      await app.close();
    }
  });

  it('publishAll processes mixed local and integration events in order', async () => {
    const { app, eventBus, uow, collection, received, TaskCompletedEvent } =
      await createHarness();
    try {
      const local = new LocalPlainEvent('first');
      const ev1 = new TaskCompletedEvent({ taskId: 't-1', projectId: 'p-1' });
      const ev2 = new TaskCompletedEvent({ taskId: 't-2', projectId: 'p-2' });

      await uow.run(async () => {
        await eventBus.publishAll([local, ev1, ev2]);
        expect(received).toEqual([local]);
      });

      expect(collection.docs.map((d) => (d.envelope.data as any).taskId)).toEqual([
        't-1',
        't-2',
      ]);
      expect(received).toEqual([local, ev1, ev2]);
    } finally {
      await app.close();
    }
  });

  it('rejects publish() synchronously from callbacks scheduled inside uow.run after commit or rollback (setTimeout / unawaited promise / afterCommit)', async () => {
    const collection = new InMemoryOutboxCollection();
    // Use real UnitOfWork backed by a stub session so we test real UnitOfWork state transitions
    const stubSession = {
      active: false,
      inTransaction() {
        return this.active;
      },
      startTransaction() {
        this.active = true;
      },
      async commitTransaction() {
        this.active = false;
      },
      async abortTransaction() {
        this.active = false;
      },
      async endSession() {
        return undefined;
      },
    };
    const realUow = new UnitOfWork(
      { startSession: async () => stubSession } as any,
      { maxAttempts: 1, retryDelayMs: 0 },
    );

    resetDecoratedIntegrationEvents();
    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: TaskCompletedData,
    })
    class RealUowTaskCompletedEvent extends BaseEvent<TaskCompletedData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot({ exchange: 'pm.events' }),
        EventPublishModule.forFeature([RealUowTaskCompletedEvent]),
      ],
      providers: [
        {
          provide: getDatabaseConnectionToken(),
          useValue: createFakeConnection(collection),
        },
        { provide: UnitOfWork, useValue: realUow },
      ],
    })
    class RealUowApp {}

    const realApp = await NestFactory.create(RealUowApp, {
      logger: false,
      abortOnError: false,
    });
    await realApp.init();
    const realBus = realApp.get(EventBus);

    try {
      let timerErr: unknown;
      let promiseErr: unknown;
      let afterCommitErr: unknown;
      let timerDone!: Promise<void>;
      let promiseDone!: Promise<void>;

      await realUow.run(async () => {
        timerDone = new Promise<void>((resolve) => {
          setTimeout(() => {
            try {
              realBus.publish(
                new RealUowTaskCompletedEvent({ taskId: 'late-timer', projectId: 'p' }),
              );
            } catch (e) {
              timerErr = e;
            }
            resolve();
          }, 15);
        });

        promiseDone = Promise.resolve()
          .then(() => new Promise((r) => setTimeout(r, 15)))
          .then(() => {
            try {
              realBus.publish(
                new RealUowTaskCompletedEvent({ taskId: 'late-promise', projectId: 'p' }),
              );
            } catch (e) {
              promiseErr = e;
            }
          });

        realUow.afterCommit(() => {
          try {
            realBus.publish(
              new RealUowTaskCompletedEvent({ taskId: 'in-after-commit', projectId: 'p' }),
            );
          } catch (e) {
            afterCommitErr = e;
          }
        });
      });

      await Promise.all([timerDone, promiseDone]);
      expect(timerErr).toBeInstanceOf(EventOutsideTransactionError);
      expect(promiseErr).toBeInstanceOf(EventOutsideTransactionError);
      expect(afterCommitErr).toBeInstanceOf(EventOutsideTransactionError);
      expect(collection.docs).toHaveLength(0);

      // Rolled-back transaction variant
      let rollbackTimerErr: unknown;
      let rollbackTimerDone!: Promise<void>;
      await expect(
        realUow.run(async () => {
          rollbackTimerDone = new Promise<void>((resolve) => {
            setTimeout(() => {
              try {
                realBus.publish(
                  new RealUowTaskCompletedEvent({ taskId: 'late-rb', projectId: 'p' }),
                );
              } catch (e) {
                rollbackTimerErr = e;
              }
              resolve();
            }, 15);
          });
          throw new Error('abort-tx');
        }),
      ).rejects.toThrow('abort-tx');

      await rollbackTimerDone;
      expect(rollbackTimerErr).toBeInstanceOf(EventOutsideTransactionError);
      expect(collection.docs).toHaveLength(0);

      // G1: microtask landing right after beforeCommit loop drains before commitTransaction
      let microtaskErr: unknown;
      let microtaskDone!: Promise<void>;
      await realUow.run(async () => {
        realUow.beforeCommit(() => {
          microtaskDone = Promise.resolve()
            .then(() => undefined)
            .then(() => {
              try {
                realBus.publish(
                  new RealUowTaskCompletedEvent({
                    taskId: 'microtask-gap',
                    projectId: 'p-g1',
                  }),
                );
              } catch (e) {
                microtaskErr = e;
              }
            });
        });
      });

      await microtaskDone;
      expect(microtaskErr).toBeInstanceOf(EventOutsideTransactionError);
      expect(collection.docs).toHaveLength(0);
    } finally {
      await realApp.close();
    }
  });

  it('carries actor and validated activity block in outbox envelope and throws EventValidationError on invalid activity', async () => {
    class ActivityTaskData {
      @IsString()
      taskId!: string;

      @IsString()
      taskTitle!: string;

      @IsString()
      projectId!: string;

      @IsString()
      projectName!: string;
    }

    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: ActivityTaskData,
      activity: (d) => ({
        target: { type: 'task', id: d.taskId, label: d.taskTitle },
        ...(d.projectId === '__no_scope__'
          ? {}
          : { scope: { projectId: d.projectId, label: d.projectName } }),
      }),
    })
    class ActivityTaskCompletedEvent extends BaseEvent<ActivityTaskData> {}

    @IntegrationEvent({
      type: 'task',
      action: 'broken_activity',
      version: 1,
      data: ActivityTaskData,
      activity: () => {
        throw new Error('extractor-boom');
      },
    })
    class BrokenActivityEvent extends BaseEvent<ActivityTaskData> {}

    const collection = new InMemoryOutboxCollection();
    const uow = new FakeUnitOfWork();

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot({ exchange: 'pm.events' }),
        EventPublishModule.forFeature([
          ActivityTaskCompletedEvent,
          BrokenActivityEvent,
        ]),
      ],
      providers: [
        {
          provide: getDatabaseConnectionToken(),
          useValue: createFakeConnection(collection),
        },
        { provide: UnitOfWork, useValue: uow },
      ],
    })
    class ActivityApp {}

    const app = await NestFactory.create(ActivityApp, {
      logger: false,
      abortOnError: false,
    });
    await app.init();
    const eventBus = app.get(EventBus);

    try {
      // 1. Valid user actor + activity with scope
      await RequestContext.run(
        { requestId: 'req-act-1', actor: { type: 'user', id: 'user-55' } },
        async () => {
          await uow.run(async () => {
            eventBus.publish(
              new ActivityTaskCompletedEvent({
                taskId: 't-1',
                taskTitle: 'A'.repeat(200),
                projectId: 'p-1',
                projectName: 'B'.repeat(200),
              }),
            );
          });
        },
      );
      expect(collection.docs).toHaveLength(1);
      expect(collection.docs[0].envelope.actor).toEqual({
        type: 'user',
        id: 'user-55',
      });
      expect(collection.docs[0].envelope.activity).toEqual({
        target: { type: 'task', id: 't-1', label: 'A'.repeat(200) },
        scope: { projectId: 'p-1', label: 'B'.repeat(200) },
      });

      // 2. Valid activity without scope + system actor fallback
      await uow.run(async () => {
        eventBus.publish(
          new ActivityTaskCompletedEvent({
            taskId: 't-2',
            taskTitle: 'Global',
            projectId: '__no_scope__',
            projectName: '',
          }),
        );
      });
      expect(collection.docs).toHaveLength(2);
      expect(collection.docs[1].envelope.actor).toEqual({
        type: 'system',
        id: 'w-resource-management',
      });
      expect(collection.docs[1].envelope.activity).toEqual({
        target: { type: 'task', id: 't-2', label: 'Global' },
      });
      expect(Object.hasOwn(collection.docs[1].envelope.activity!, 'scope')).toBe(
        false,
      );

      // 3. Invalid activity fields throw EventValidationError on publish and write nothing
      const invalidCases = [
        { taskId: '', taskTitle: 'ok', projectId: 'p-1', projectName: 'Proj' },
        { taskId: 't-1', taskTitle: '   ', projectId: 'p-1', projectName: 'Proj' },
        {
          taskId: 't-1',
          taskTitle: 'x'.repeat(201),
          projectId: 'p-1',
          projectName: 'Proj',
        },
        { taskId: 't-1', taskTitle: 'ok', projectId: ' ', projectName: 'Proj' },
        { taskId: 't-1', taskTitle: 'ok', projectId: 'p-1', projectName: '' },
        {
          taskId: 't-1',
          taskTitle: 'ok',
          projectId: 'p-1',
          projectName: 'y'.repeat(201),
        },
      ];
      await uow.run(async () => {
        for (const bad of invalidCases) {
          expect(() =>
            eventBus.publish(new ActivityTaskCompletedEvent(bad)),
          ).toThrow(EventValidationError);
        }
        expect(() =>
          eventBus.publish(
            new BrokenActivityEvent({
              taskId: 't-1',
              taskTitle: 'ok',
              projectId: 'p-1',
              projectName: 'Proj',
            }),
          ),
        ).toThrow(EventValidationError);
      });
      expect(collection.docs).toHaveLength(2);
    } finally {
      await app.close();
    }
  });

  it('carries validated approval block (with/without activity) in outbox envelope and throws EventValidationError on invalid approval', async () => {
    class ApprovalPublishData {
      @IsString()
      subjectId!: string;

      @IsString()
      subjectLabel!: string;

      @IsString()
      projectId!: string;

      @IsString()
      projectName!: string;
    }

    let nextApproval: any;

    @IntegrationEvent({
      type: 'timesheet',
      action: 'submitted',
      version: 1,
      data: ApprovalPublishData,
      activity: (d) => ({
        target: { type: 'timesheet', id: d.subjectId, label: d.subjectLabel },
        scope: { projectId: d.projectId, label: d.projectName },
      }),
      approval: () => nextApproval,
    })
    class ApprovalRequestEvent extends BaseEvent<ApprovalPublishData> {}

    @IntegrationEvent({
      type: 'timesheet',
      action: 'broken_approval',
      version: 1,
      data: ApprovalPublishData,
      approval: () => {
        throw new Error('approval-extractor-boom');
      },
    })
    class BrokenApprovalEvent extends BaseEvent<ApprovalPublishData> {}

    const collection = new InMemoryOutboxCollection();
    const uow = new FakeUnitOfWork();

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot({ exchange: 'pm.events' }),
        EventPublishModule.forFeature([
          ApprovalRequestEvent,
          BrokenApprovalEvent,
        ]),
      ],
      providers: [
        {
          provide: getDatabaseConnectionToken(),
          useValue: createFakeConnection(collection),
        },
        { provide: UnitOfWork, useValue: uow },
      ],
    })
    class ApprovalPublishApp {}

    const app = await NestFactory.create(ApprovalPublishApp, {
      logger: false,
      abortOnError: false,
    });
    await app.init();
    const eventBus = app.get(EventBus);

    const baseData = {
      subjectId: 'ts-1',
      subjectLabel: 'Week 49',
      projectId: 'p-1',
      projectName: 'Apollo',
    };

    try {
      // 1. Valid request with scope + activity
      nextApproval = {
        intent: 'request',
        subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'p-1', label: 'Apollo' },
        approvers: ['pm-1', 'pm-2'],
      };
      await RequestContext.run(
        { requestId: 'req-ap-1', actor: { type: 'user', id: 'emp-1' } },
        async () => {
          await uow.run(async () => {
            eventBus.publish(new ApprovalRequestEvent(baseData));
          });
        },
      );
      expect(collection.docs).toHaveLength(1);
      expect(collection.docs[0].envelope.approval).toEqual(nextApproval);
      expect(collection.docs[0].envelope.activity).toEqual({
        target: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
        scope: { projectId: 'p-1', label: 'Apollo' },
      });

      // 2. Valid reassign with empty approvers
      nextApproval = {
        intent: 'reassign',
        scope: { projectId: 'p-1', label: 'Apollo' },
        approvers: [],
      };
      await uow.run(async () => {
        eventBus.publish(new ApprovalRequestEvent(baseData));
      });
      expect(collection.docs).toHaveLength(2);
      expect(collection.docs[1].envelope.approval).toEqual(nextApproval);

      // 3. Invalid approval cases throw EventValidationError and write nothing
      const invalidApprovals: unknown[] = [
        undefined,
        null,
        { intent: 'other', approvers: [] },
        {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-1', label: '' },
          approvers: ['pm-1'],
        },
        {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-1', label: 'x'.repeat(201) },
          approvers: ['pm-1'],
        },
        {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-1', label: 'ok' },
          approvers: ['pm-1', 'pm-1'],
        },
        {
          intent: 'request',
          subject: { type: 'timesheet', id: 'ts-1', label: 'ok' },
          approvers: Array.from({ length: 51 }, (_, i) => `u-${i}`),
        },
        {
          intent: 'reassign',
          approvers: ['pm-1'],
        },
      ];

      await uow.run(async () => {
        for (const bad of invalidApprovals) {
          nextApproval = bad;
          expect(() =>
            eventBus.publish(new ApprovalRequestEvent(baseData)),
          ).toThrow(EventValidationError);
        }
        expect(() =>
          eventBus.publish(new BrokenApprovalEvent(baseData)),
        ).toThrow(EventValidationError);
      });
      expect(collection.docs).toHaveLength(2);
    } finally {
      await app.close();
    }
  });
});

import 'reflect-metadata';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule } from '@nestjs/cqrs';
import { IsString } from 'class-validator';
import { getDatabaseConnectionToken, UnitOfWork } from '@lib-infrastructure/database';
import {
  BaseEvent,
  EventPublishModule,
  IntegrationEvent,
  resetDecoratedIntegrationEvents,
} from '../src';
import {
  createFakeConnection,
  FakeUnitOfWork,
  InMemoryOutboxCollection,
} from './test-doubles';

class DummyData {
  @IsString()
  id!: string;
}

async function bootApp(moduleClass: any) {
  return NestFactory.create(moduleClass, {
    logger: false,
    abortOnError: false,
  });
}

describe('EventPublishModule registry & boot validation', () => {
  const originalServiceName = process.env.SERVICE_NAME;

  beforeEach(() => {
    process.env.SERVICE_NAME = 'w-test-service';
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

  function baseProviders() {
    const collection = new InMemoryOutboxCollection();
    const uow = new FakeUnitOfWork();
    return [
      { provide: getDatabaseConnectionToken(), useValue: createFakeConnection(collection) },
      { provide: UnitOfWork, useValue: uow },
    ];
  }

  it('boots cleanly with valid events registered in root and nested feature modules', async () => {
    @IntegrationEvent({ type: 'task', action: 'completed', version: 1, data: DummyData })
    class TaskCompletedV1 extends BaseEvent<DummyData> {}

    @IntegrationEvent({ type: 'task', action: 'completed', version: 2, data: DummyData })
    class TaskCompletedV2 extends BaseEvent<DummyData> {}

    @Module({
      imports: [EventPublishModule.forFeature([TaskCompletedV2])],
    })
    class NestedFeatureModule {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot({ exchange: 'pm.events' }),
        EventPublishModule.forFeature([TaskCompletedV1]),
        NestedFeatureModule,
      ],
      providers: baseProviders(),
    })
    class ValidApp {}

    const app = await bootApp(ValidApp);
    await app.close();
  });

  it('allows idempotent registration of the same event class across feature modules', async () => {
    @IntegrationEvent({ type: 'task', action: 'reopened', version: 1, data: DummyData })
    class TaskReopened extends BaseEvent<DummyData> {}

    @Module({
      imports: [EventPublishModule.forFeature([TaskReopened])],
    })
    class FeatureA {}

    @Module({
      imports: [EventPublishModule.forFeature([TaskReopened])],
    })
    class FeatureB {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot(),
        FeatureA,
        FeatureB,
      ],
      providers: baseProviders(),
    })
    class App {}

    const app = await bootApp(App);
    await app.close();
  });

  it('fails at NestFactory.create when SERVICE_NAME is missing or blank', async () => {
    @IntegrationEvent({ type: 'task', action: 'created', version: 1, data: DummyData })
    class TaskCreated extends BaseEvent<DummyData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot(),
        EventPublishModule.forFeature([TaskCreated]),
      ],
      providers: baseProviders(),
    })
    class App {}

    delete process.env.SERVICE_NAME;
    await expect(bootApp(App)).rejects.toThrow(/SERVICE_NAME/);

    process.env.SERVICE_NAME = '   ';
    await expect(bootApp(App)).rejects.toThrow(/SERVICE_NAME/);
  });

  it('fails at NestFactory.create on duplicate type.action.version across classes', async () => {
    @IntegrationEvent({ type: 'task', action: 'completed', version: 1, data: DummyData })
    class TaskCompletedA extends BaseEvent<DummyData> {}

    @IntegrationEvent({ type: 'task', action: 'completed', version: 1, data: DummyData })
    class TaskCompletedB extends BaseEvent<DummyData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot(),
        EventPublishModule.forFeature([TaskCompletedA, TaskCompletedB]),
      ],
      providers: baseProviders(),
    })
    class DupApp {}

    await expect(bootApp(DupApp)).rejects.toThrow(/duplicate/i);
  });

  it.each([
    { type: 'Task', action: 'completed', version: 1 },
    { type: 'task-item', action: 'completed', version: 1 },
    { type: '1task', action: 'completed', version: 1 },
    { type: 'task', action: 'Completed', version: 1 },
    { type: 'task', action: 'done-now', version: 1 },
    { type: 'task', action: 'task.done', version: 1 },
    { type: 'task', action: '*', version: 1 },
    { type: '', action: 'completed', version: 1 },
    { type: 'task', action: 'completed', version: 0 },
    { type: 'task', action: 'completed', version: -1 },
    { type: 'task', action: 'completed', version: 1.5 },
  ])(
    'fails at NestFactory.create on invalid event metadata %p',
    async ({ type, action, version }) => {
      resetDecoratedIntegrationEvents();

      @IntegrationEvent({ type, action, version, data: DummyData })
      class InvalidEvent extends BaseEvent<DummyData> {}

      @Module({
        imports: [
          CqrsModule.forRoot(),
          EventPublishModule.forRoot(),
          EventPublishModule.forFeature([InvalidEvent]),
        ],
        providers: baseProviders(),
      })
      class InvalidApp {}

      await expect(bootApp(InvalidApp)).rejects.toThrow(/Invalid/i);
    },
  );

  it('fails at NestFactory.create when a class has @IntegrationEvent but is not passed to forFeature', async () => {
    @IntegrationEvent({ type: 'task', action: 'archived', version: 1, data: DummyData })
    class ForgottenEvent extends BaseEvent<DummyData> {}

    // Reference class so bundler/TS keeps decorator execution
    expect(ForgottenEvent.name).toBe('ForgottenEvent');

    @Module({
      imports: [CqrsModule.forRoot(), EventPublishModule.forRoot()],
      providers: baseProviders(),
    })
    class MissingFeatureApp {}

    await expect(bootApp(MissingFeatureApp)).rejects.toThrow(/ForgottenEvent|forFeature/i);
  });

  it('fails at NestFactory.create when forFeature receives an undecorated class or non-BaseEvent class', async () => {
    class UndecoratedEvent extends BaseEvent<DummyData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot(),
        EventPublishModule.forFeature([UndecoratedEvent]),
      ],
      providers: baseProviders(),
    })
    class UndecoratedApp {}

    await expect(bootApp(UndecoratedApp)).rejects.toThrow(/IntegrationEvent/i);

    resetDecoratedIntegrationEvents();

    @IntegrationEvent({ type: 'task', action: 'broken', version: 1, data: DummyData })
    class NotExtendingBaseEvent {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot(),
        EventPublishModule.forFeature([NotExtendingBaseEvent as any]),
      ],
      providers: baseProviders(),
    })
    class NotBaseEventApp {}

    await expect(bootApp(NotBaseEventApp)).rejects.toThrow(/BaseEvent/i);
  });

  it('fails at NestFactory.create when @IntegrationEvent activity option is not a function', async () => {
    @IntegrationEvent({
      type: 'task',
      action: 'bad_activity',
      version: 1,
      data: DummyData,
      activity: 'not-a-function' as any,
    })
    class BadActivityMetaEvent extends BaseEvent<DummyData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot(),
        EventPublishModule.forFeature([BadActivityMetaEvent]),
      ],
      providers: baseProviders(),
    })
    class BadActivityMetaApp {}

    await expect(bootApp(BadActivityMetaApp)).rejects.toThrow(/activity/i);
  });

  it('fails at NestFactory.create when @IntegrationEvent approval option is not a function', async () => {
    @IntegrationEvent({
      type: 'task',
      action: 'bad_approval',
      version: 1,
      data: DummyData,
      approval: 'not-a-function' as any,
    })
    class BadApprovalMetaEvent extends BaseEvent<DummyData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot(),
        EventPublishModule.forFeature([BadApprovalMetaEvent]),
      ],
      providers: baseProviders(),
    })
    class BadApprovalMetaApp {}

    await expect(bootApp(BadApprovalMetaApp)).rejects.toThrow(/approval/i);
  });
});

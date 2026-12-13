import * as observability from '@lib-infrastructure/observability';
import 'reflect-metadata';
import { Controller, Module } from '@nestjs/common';
import { ModuleRef, NestFactory } from '@nestjs/core';
import { CqrsModule } from '@nestjs/cqrs';
import { IsString } from 'class-validator';
import { RequestContext } from '@lib-infrastructure/core';
import { UnitOfWork, getDatabaseConnectionToken } from '@lib-infrastructure/database';
import { COMMAND_EXTRA, CONSUMED_COMMAND_EXTRA, RabbitMQService } from '@lib-infrastructure/rabbitmq';
import {
  BaseCommand, CommandBus, CommandRegistry, CommandPublishModule,
  CommandOutsideTransactionError, CommandValidationError, EventPublishModule,
  OutgoingCommand, OutboxRelayService, ConsumedCommand, parseCommandTargets,
  resetDecoratedOutgoingCommands, resetDecoratedIntegrationEvents,
} from '../src';
import { resolveEventPublishOptions } from '../src/lib/contracts';
import { FakeUnitOfWork, InMemoryOutboxCollection, createFakeConnection, type FakeOutboxDoc } from './test-doubles';

class Data { @IsString() label!: string; }
function declare(target = 'service-x', pattern = 'approval.create_request', version = 1) {
  @OutgoingCommand({ target, pattern, version, data: Data })
  class Command extends BaseCommand<Data> {}
  return Command;
}
describe('commands', () => {
  const original = process.env.SERVICE_NAME;
  beforeEach(() => {
    process.env.SERVICE_NAME = 'service-a';
    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();
  });
  afterAll(() => {
    if (original === undefined) delete process.env.SERVICE_NAME;
    else process.env.SERVICE_NAME = original;
    resetDecoratedOutgoingCommands();
  });
  it('fills UUID, metadata, actor and request context, with safe background defaults', () => {
    const Command = declare();
    const background = new Command({ label: 'a' });
    expect(background.id).toMatch(/^[0-9a-f-]{36}$/);
    expect(background.correlationId).toBe(background.id);
    expect(background.actor).toEqual({ type: 'system', id: 'service-a' });
    const command = RequestContext.run({ requestId: 'request', causationId: 'cause', actor: { type: 'user', id: 'user' } }, () => new Command({ label: 'b' }));
    expect(command).toMatchObject({ pattern: 'approval.create_request', version: 1, target: 'service-x', source: 'service-a', correlationId: 'request', causationId: 'cause', actor: { type: 'user', id: 'user' } });
    expect(new Date(command.occurredAt).toISOString()).toBe(command.occurredAt);
  });
  it.each(['missing', '=queue', 'target=', 'a=b=c', 'a=b,', 'a=b,a=c', 'a=amq.reserved', 'a=queue name', 'a=' + 'q'.repeat(252)])('rejects malformed targets: %s', value => {
    expect(() => parseCommandTargets(value)).toThrow('RABBITMQ_COMMAND_TARGETS');
  });
  it('maps explicit targets and defaults', () => {
    expect([...parseCommandTargets(' w-x=queue-x , w-y=queue-y ')]).toEqual([['w-x', 'queue-x'], ['w-y', 'queue-y']]);
    const registry = new CommandRegistry();
    registry.registerAndValidate([], new Set(), 'a', 'w-x=queue-x');
    expect(registry.queueFor('w-x')).toBe('queue-x');
    expect(registry.queueFor('w-z')).toBe('w-z');
  });
  it('rejects missing service, duplicate keys, bad patterns, unregistered classes and invalid DTO classes', () => {
    const A = declare();
    const B = declare();
    const registry = new CommandRegistry();
    expect(() => registry.registerAndValidate([A], new Set([A]), '')).toThrow('SERVICE_NAME');
    expect(() => registry.registerAndValidate([A, B], new Set([A, B]), 'a')).toThrow('Duplicate');
    expect(() => registry.registerAndValidate([], new Set([A]), 'a')).toThrow('forFeature');
    for (const pattern of ['approval', 'Approval.create', 'approval.*', 'approval/create']) {
      const Invalid = declare('x', pattern);
      expect(() => registry.registerAndValidate([Invalid], new Set([Invalid]), 'a')).toThrow('pattern');
    }
    @OutgoingCommand({ target: 'x', pattern: 'approval.create', version: 0, data: Object })
    class InvalidMetadata extends BaseCommand<object> {}
    expect(() => registry.registerAndValidate([InvalidMetadata], new Set([InvalidMetadata]), 'a')).toThrow('Invalid command version');
    expect(() => registry.registerAndValidate([InvalidMetadata], new Set([InvalidMetadata]), 'a')).toThrow('Invalid command data class');
    const OtherTarget = declare('service-y');
    registry.registerAndValidate([A, OtherTarget], new Set([A, OtherTarget]), 'a');
  });
  it.each(['duplicate', 'pattern', 'missing', 'source', 'targets'])('fails startup for %s configuration', async mode => {
    const A = declare('service-x', mode === 'pattern' ? 'invalid' : 'approval.create_request');
    const classes = mode === 'missing' ? [] : [A];
    if (mode === 'duplicate') classes.push(declare());
    if (mode === 'source') delete process.env.SERVICE_NAME;
    const targets = process.env.RABBITMQ_COMMAND_TARGETS;
    if (mode === 'targets') process.env.RABBITMQ_COMMAND_TARGETS = 'malformed';
    @Module({
      imports: [CqrsModule.forRoot(), EventPublishModule.forRoot(), ...(mode === 'missing' ? [] : [CommandPublishModule.forFeature(classes)])],
      providers: [
        { provide: UnitOfWork, useValue: new FakeUnitOfWork() },
        { provide: getDatabaseConnectionToken(), useValue: createFakeConnection(new InMemoryOutboxCollection()) },
      ],
    }) class App {}
    try {
      await expect(NestFactory.create(App, { logger: false, abortOnError: false })).rejects.toThrow();
    } finally {
      if (targets === undefined) delete process.env.RABBITMQ_COMMAND_TARGETS;
      else process.env.RABBITMQ_COMMAND_TARGETS = targets;
    }
  });
  it('marks consumed commands for direct transport without topic bindings and requires consume runtime', async () => {
    @Controller()
    class Consumer {
      @ConsumedCommand({ pattern: 'approval.create_request', version: 1, data: Data })
      handle(): void {}
    }
    const extras = Reflect.getMetadata('microservices:pattern_extras', Consumer.prototype.handle);
    expect(extras).toMatchObject({ [COMMAND_EXTRA]: true, [CONSUMED_COMMAND_EXTRA]: true });
    @Module({ controllers: [Consumer] }) class MissingConsumeModule {}
    await expect(NestFactory.create(MissingConsumeModule, { logger: false, abortOnError: false })).rejects.toThrow('EventConsumeRuntime');
  });
  it('enlists synchronously without await; validates immediately and rejects late/outside sends', async () => {
    const carrier = { traceparent: '00-12345678901234567890123456789012-1234567890123456-01', tracestate: 'vendor=value' };
    jest.spyOn(observability, 'currentTraceContext').mockReturnValue(carrier);
    const Command = declare();
    const registry = new CommandRegistry();
    registry.registerAndValidate([Command], new Set([Command]), 'service-a');
    const uow = new FakeUnitOfWork();
    const collection = new InMemoryOutboxCollection();
    const ref = { get: (token: unknown) => token === UnitOfWork ? uow : createFakeConnection(collection) } as ModuleRef;
    const bus = new CommandBus(resolveEventPublishOptions(), registry, ref);
    expect(() => bus.send(new Command({ label: 'x' }))).toThrow(CommandOutsideTransactionError);
    await uow.run(async () => {
      expect(() => bus.send(new Command({ label: 2 as any }))).toThrow(CommandValidationError);
      const data = { label: 'snapshot' };
      bus.send(new Command(data));
      data.label = 'mutated';
      expect(collection.docs).toHaveLength(0);
    });
    expect(collection.docs).toHaveLength(1);
    expect(collection.docs[0]).toMatchObject({ traceContext: carrier, kind: 'command', destination: 'service-x', routingKey: 'service-x', envelope: { data: { label: 'snapshot' } } });
    await expect(uow.run(async () => { bus.send(new Command({ label: 'rollback' })); throw new Error('rollback'); })).rejects.toThrow('rollback');
    expect(collection.docs).toHaveLength(1);
  });
  it.each([
    { causationId: 'cause' },
    { id: 'not-a-uuid' },
    { occurredAt: 'not-a-timestamp' },
    { correlationId: '' },
  ])('rejects invalid wire metadata synchronously before enlistment: %j', async invalid => {
    const Command = declare();
    const registry = new CommandRegistry();
    registry.registerAndValidate([Command], new Set([Command]), 'service-a');
    const uow = new FakeUnitOfWork();
    const collection = new InMemoryOutboxCollection();
    const ref = { get: (token: unknown) => token === UnitOfWork ? uow : createFakeConnection(collection) } as ModuleRef;
    const bus = new CommandBus(resolveEventPublishOptions(), registry, ref);
    const enlist = jest.spyOn(uow, 'beforeCommit');
    await expect(uow.run(async () => {
      const command = Object.assign(new Command({ label: 'invalid' }), invalid);
      expect(() => bus.send(command)).toThrow(CommandValidationError);
    })).resolves.toBeUndefined();
    expect(enlist).not.toHaveBeenCalled();
    expect(collection.docs).toHaveLength(0);
    await uow.run(async () => bus.send(new Command({ label: 'valid' })));
    expect(collection.docs).toHaveLength(1);
  });
  it('boots nested command features and isolates failed destinations, including legacy events', async () => {
    const X = declare();
    const Y = declare('service-y');
    const collection = new InMemoryOutboxCollection();
    const uow = new FakeUnitOfWork();
    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const publishCommand = jest.fn(async (command: BaseCommand) => {
      if (command.target === 'service-x') throw Object.assign(new Error('secret=hidden'), { name: 'UnroutableCommandError', code: 'UNROUTABLE' });
    });
    @Module({ imports: [CommandPublishModule.forFeature([Y])] }) class Nested {}
    @Module({
      imports: [CqrsModule.forRoot(), EventPublishModule.forRoot({ relay: { intervalMs: 60000 } }), CommandPublishModule.forFeature([X]), Nested],
      providers: [
        { provide: UnitOfWork, useValue: uow },
        { provide: getDatabaseConnectionToken(), useValue: createFakeConnection(collection) },
        { provide: RabbitMQService, useValue: { publishEvent, publishCommand } },
      ],
    }) class App {}
    const app = await NestFactory.create(App, { logger: false, abortOnError: false });
    try {
      await app.init();
      expect(collection.createdIndexes).toEqual([]);
      const bus = app.get(CommandBus);
      await uow.run(async () => {
        bus.send(new X({ label: 'x1' })); bus.send(new X({ label: 'x2' })); bus.send(new Y({ label: 'y1' }));
      });
      const legacy = { ...collection.docs[0], _id: 'legacy', kind: undefined, destination: undefined, routingKey: 'task.done', envelope: { id: 'legacy', type: 'task', action: 'done', data: {} } } as FakeOutboxDoc;
      collection.docs.push(legacy);
      const relay = app.get(OutboxRelayService);
      expect(await relay.processBatch()).toBe(2);
      expect(publishEvent).toHaveBeenCalledTimes(1);
      expect(publishCommand.mock.calls.map(([command]) => command.target)).toEqual(['service-x', 'service-y']);
      expect(collection.docs[0]).toMatchObject({ status: 'pending', attempts: 1, lastError: { category: 'unroutable' } });
      expect(JSON.stringify(collection.docs[0].lastError)).not.toContain('hidden');
      expect(collection.docs[1]).toMatchObject({ status: 'pending', attempts: 0 });
      await relay.processBatch();
      expect(publishCommand).toHaveBeenCalledTimes(2);
    } finally { await app.close(); }
  });
});

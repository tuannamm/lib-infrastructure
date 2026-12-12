import 'reflect-metadata';
import { Catch, Controller, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus } from '@nestjs/cqrs';
import { Payload, Server, type CustomTransportStrategy, type RpcExceptionFilter } from '@nestjs/microservices';
import { IsString } from 'class-validator';
import type { Connection } from 'mongoose';
import { isObservable, lastValueFrom, of, throwError } from 'rxjs';
import { RequestContext } from '@lib-infrastructure/core';
import { DatabaseModule, UnitOfWork, getDatabaseConnectionToken } from '@lib-infrastructure/database';
import { acquireTestInfra, type TestInfraScope } from '@lib-infrastructure/jest-preset/test-infra';
import { RabbitMQService, isNonRetryableError } from '@lib-infrastructure/rabbitmq';
import {
  BaseCommand, BaseEvent, CommandBus, CommandValidationError, EventValidationError, CommandPublishModule, ConsumedCommand,
  EventConsumeModule, EventPublishModule, IntegrationEvent, OutgoingCommand, OutboxRelayService,
  resetDecoratedIntegrationEvents, resetDecoratedOutgoingCommands,
  type ConsumedCommandEnvelope, type OutboxRecord,
} from '../src';
import { createTestIndexes } from '@lib-infrastructure/jest-preset/test-infra';
import { OUTBOX_TEST_INDEXES } from './index-specs';

class Data { @IsString() label!: string; }
@Catch()
class Passthrough implements RpcExceptionFilter {
  catch(exception: unknown) { return throwError(() => exception); }
}
class TestServer extends Server implements CustomTransportStrategy {
  override listen(callback: () => void): void { callback(); }
  override close(): void {}
  override on(): this { return this; }
  override unwrap<T>(): T { return this as unknown as T; }
  async dispatch(pattern: string, data: unknown): Promise<unknown> {
    const handler = this.getHandlerByPattern(pattern);
    if (!handler) throw new Error('Missing command handler');
    const result = await handler(data, {});
    return lastValueFrom(isObservable(result) ? result : of(result), { defaultValue: undefined });
  }
}
describe('command Mongo replica-set transactions', () => {
  let infra: TestInfraScope | undefined;
  const source = 'cm2-consumer';
  const previous = process.env.SERVICE_NAME;
  beforeAll(async () => {
    infra = await acquireTestInfra({ project: 'lib-events', suite: 'command', services: ['mongo'] });
  }, 120000);
  afterAll(async () => {
    if (previous === undefined) delete process.env.SERVICE_NAME; else process.env.SERVICE_NAME = previous;
    resetDecoratedOutgoingCommands(); resetDecoratedIntegrationEvents();
    await infra?.cleanup();
  });
  it('commits unawaited sends, rolls back business/outbox together, isolates destinations and deduplicates inbox', async () => {
    process.env.SERVICE_NAME = source;
    resetDecoratedOutgoingCommands(); resetDecoratedIntegrationEvents();
    @OutgoingCommand({ target: source, pattern: 'approval.create_request', version: 1, data: Data })
    class Create extends BaseCommand<Data> {}
    @OutgoingCommand({ target: 'service-x', pattern: 'approval.create_request', version: 1, data: Data })
    class X extends BaseCommand<Data> {}
    @OutgoingCommand({ target: 'service-y', pattern: 'approval.create_request', version: 1, data: Data })
    class Y extends BaseCommand<Data> {}
    @IntegrationEvent({ type: 'task', action: 'completed', version: 1, data: Data })
    class Completed extends BaseEvent<Data> {}
    let connection: Connection;
    let uow: UnitOfWork;
    let calls = 0;
    const contexts: unknown[] = [];
    @Controller()
    class Consumer {
      @ConsumedCommand({ pattern: 'approval.create_request', version: 1, data: Data })
      async handle(@Payload() command: ConsumedCommandEnvelope<Data>): Promise<void> {
        calls++;
        contexts.push(RequestContext.current());
        expect(command.data).toBeInstanceOf(Data);
        await connection.db!.collection('handled').insertOne({ commandId: command.id }, { session: uow.currentSession() });
        if (command.data.label === 'fail') throw new Error('temporary');
      }
    }
    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const publishCommand = jest.fn(async (command: BaseCommand) => {
      if (command.target === 'service-x') throw Object.assign(new Error('secret=must-not-persist'), { name: 'UnroutableCommandError', code: 'UNROUTABLE' });
    });
    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: infra!.mongo!.uri }),
        CqrsModule.forRoot(),
        EventPublishModule.forRoot({ relay: { intervalMs: 60000 } }),
        EventPublishModule.forFeature([Completed]),
        CommandPublishModule.forFeature([Create, X, Y]), EventConsumeModule.forRoot(),
      ],
      controllers: [Consumer],
      providers: [{ provide: RabbitMQService, useValue: { publishEvent, publishCommand } }],
    }) class App {}
    const server = new TestServer();
    const app = await NestFactory.createMicroservice(App, { strategy: server, logger: false, abortOnError: false });
    app.useGlobalFilters(new Passthrough());
    try {
      await app.listen();
      connection = app.get(getDatabaseConnectionToken()); uow = app.get(UnitOfWork);
      const bus = app.get(CommandBus);
      const outbox = connection.db!.collection<OutboxRecord>('event_outbox');
      await createTestIndexes(connection, OUTBOX_TEST_INDEXES);
      for (const kind of ['command', 'event'] as const) {
        const label = 'invalid-' + kind;
        let invalid!: BaseCommand<Data> | BaseEvent<Data>;
        const errorClass = kind === 'command' ? CommandValidationError : EventValidationError;
        await expect(RequestContext.run({ causationId: 'cause' }, () => uow.run(async () => {
          await connection.db!.collection('business').insertOne({ label }, { session: uow.currentSession() });
          if (kind === 'command') {
            invalid = new Create({ label });
            bus.send(invalid as BaseCommand<Data>);
          } else {
            invalid = new Completed({ label });
            app.get(EventBus).publish(invalid);
          }
        }))).rejects.toBeInstanceOf(errorClass);
        expect(await outbox.countDocuments({ _id: invalid.id })).toBe(0);
        expect(await connection.db!.collection('business').countDocuments({ label })).toBe(0);
      }
      const command = RequestContext.run({ requestId: 'correlation', actor: { type: 'user', id: 'actor' } }, () => new Create({ label: 'commit' }));
      await uow.run(async () => {
        await connection.db!.collection('business').insertOne({ label: 'commit' }, { session: uow.currentSession() });
        bus.send(command);
      });
      expect(await outbox.findOne({ _id: command.id })).toMatchObject({ kind: 'command', destination: source, envelope: { correlationId: 'correlation' } });
      const rollback = new Create({ label: 'rollback' });
      await expect(uow.run(async () => {
        await connection.db!.collection('business').insertOne({ label: 'rollback' }, { session: uow.currentSession() });
        bus.send(rollback); throw new Error('rollback');
      })).rejects.toThrow('rollback');
      expect(await outbox.countDocuments({ _id: rollback.id })).toBe(0);
      expect(await connection.db!.collection('business').countDocuments({ label: 'rollback' })).toBe(0);
      const envelope = (await outbox.findOne({ _id: command.id }))!.envelope;
      await server.dispatch(command.pattern, { ...envelope, data: { label: 'commit', extra: 'strip' } });
      await Promise.all([server.dispatch(command.pattern, envelope), server.dispatch(command.pattern, envelope)]);
      expect(calls).toBe(1);
      expect(await connection.db!.collection('handled').countDocuments()).toBe(1);
      expect(contexts[0]).toMatchObject({ requestId: 'correlation', causationId: command.id, actor: { type: 'user', id: 'actor' } });
      expect(await connection.db!.collection('event_inbox').findOne({ _id: (source + ':' + command.id) as any })).toBeTruthy();
      const concurrent = new Create({ label: 'concurrent' });
      await Promise.all([server.dispatch(concurrent.pattern, concurrent), server.dispatch(concurrent.pattern, concurrent)]);
      expect(calls).toBe(2);
      expect(await connection.db!.collection('handled').countDocuments({ commandId: concurrent.id })).toBe(1);
      for (const invalid of [{ ...envelope, version: 2 }, { ...envelope, data: { label: 5 } }]) {
        await expect(server.dispatch(command.pattern, invalid).catch(error => { expect(isNonRetryableError(error)).toBe(true); throw error; })).rejects.toBeDefined();
      }
      const failed = new Create({ label: 'fail' });
      await expect(server.dispatch(failed.pattern, failed)).rejects.toThrow('temporary');
      expect(await connection.db!.collection('event_inbox').countDocuments({ _id: (source + ':' + failed.id) as any })).toBe(0);
      expect(await connection.db!.collection('handled').countDocuments({ commandId: failed.id })).toBe(0);
      await uow.run(async () => {
        bus.send(new X({ label: 'x-first' })); bus.send(new X({ label: 'x-second' })); bus.send(new Y({ label: 'y' }));
      });
      // Legacy event rows without kind/destination remain deliverable in the event partition.
      const event = new Completed({ label: 'event' });
      const newEvent = new Completed({ label: 'new-event' });
      await uow.run(async () => {
        app.get(EventBus).publish(event);
        app.get(EventBus).publish(newEvent);
      });
      await outbox.updateOne({ _id: event.id }, { $unset: { kind: '', destination: '' } });

      const indexName = 'event_outbox_source_kind_destination_status_fifo';
      const fifo = { createdAt: 1, seq: 1, _id: 1 } as const;
      const eventBranches = [
        { kind: 'event' as const, destination: 'pm.events' },
        { kind: 'event' as const, destination: { $exists: false } },
        { kind: { $exists: false }, destination: 'pm.events' },
        { kind: { $exists: false }, destination: { $exists: false } },
      ];
      for (const partition of [
        { kind: 'command' as const, destination: 'service-x' },
        { $or: eventBranches },
      ]) {
        const plan = await outbox.find({ source, status: 'pending', ...partition })
          .sort(fifo).hint(indexName).limit(1).explain('queryPlanner');
        const winningPlan = JSON.stringify(plan.queryPlanner.winningPlan);
        expect(winningPlan).toContain(indexName);
        expect(winningPlan).not.toContain('"stage":"SORT"');
      }
      expect(await app.get(OutboxRelayService).processBatch()).toBe(4);
      expect(publishEvent.mock.calls.map(([published]) => published.id)).toEqual([event.id, newEvent.id]);
      expect(publishCommand.mock.calls.filter(([value]) => value.target === 'service-x')).toHaveLength(1);
      expect(publishCommand.mock.calls.filter(([value]) => value.target === 'service-y')).toHaveLength(1);
      const blocked = await outbox.findOne({ kind: 'command', destination: 'service-x', attempts: 1 });
      expect(blocked?.lastError).toMatchObject({ category: 'unroutable', attempt: 1 });
      expect(JSON.stringify(blocked?.lastError)).not.toContain('must-not-persist');
      await app.get(OutboxRelayService).processBatch();
      expect(publishCommand.mock.calls.filter(([value]) => value.target === 'service-x')).toHaveLength(1);
    } finally { await app.close(); }
  }, 30000);
});

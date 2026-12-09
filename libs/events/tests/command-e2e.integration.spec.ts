import 'reflect-metadata';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { Controller, Module, type INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus } from '@nestjs/cqrs';
import { Ctx, Payload, type RmqContext } from '@nestjs/microservices';
import * as amqp from 'amqplib';
import { IsString, IsUUID, MaxLength } from 'class-validator';
import type { Connection } from 'mongoose';
import { RequestContext } from '@lib-infrastructure/core';
import {
  DatabaseModule,
  UnitOfWork,
  getDatabaseConnectionToken,
} from '@lib-infrastructure/database';
import { withDatabaseName } from '@lib-infrastructure/database/testing';
import {
  AnyEvent,
  RabbitMQModule,
  RabbitMQService,
  startRabbitMQ,
  type RmqCommand,
  type RmqEvent,
} from '@lib-infrastructure/rabbitmq';
import {
  BaseCommand,
  BaseEvent,
  CommandBus,
  CommandOutsideTransactionError,
  CommandValidationError,
  CommandPublishModule,
  ConsumedAnyEvent,
  ConsumedCommand,
  EventConsumeModule,
  EventPublishModule,
  INBOX_COLLECTION,
  IntegrationEvent,
  OUTBOX_COLLECTION,
  OutgoingCommand,
  resetDecoratedIntegrationEvents,
  resetDecoratedOutgoingCommands,
  type ConsumedCommandEnvelope,
  type ConsumedEnvelope,
  type InboxRecord,
  type OutboxRecord,
} from '../src';

class SenderCreateApprovalData {
  @IsUUID('4')
  subjectId!: string;

  @IsString()
  @MaxLength(200)
  label!: string;

  @IsString()
  extraSenderField!: string;
}

class ConsumerCreateApprovalData {
  @IsUUID('4')
  subjectId!: string;

  @IsString()
  @MaxLength(200)
  label!: string;
}

class SenderTaskCompletedData {
  @IsUUID('4')
  taskId!: string;

  @IsString()
  @MaxLength(200)
  title!: string;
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
    await delay(40);
  }
  throw new Error('Condition not reached before deadline');
}

function instrumentChannelAcks(
  app: INestApplication,
  acksByCommandId: Map<string, number>,
): void {
  const rmqServer = app.get(RabbitMQService).server as unknown as {
    setupChannel: (channel: amqp.Channel, callback: () => void) => Promise<void>;
  };
  const origSetupChannel = rmqServer.setupChannel.bind(rmqServer);
  rmqServer.setupChannel = async (
    channel: amqp.Channel,
    callback: () => void,
  ) => {
    const origAck = channel.ack.bind(channel);
    channel.ack = ((msg: amqp.Message, allUpTo?: boolean) => {
      let commandId: string | undefined;
      try {
        commandId = JSON.parse(msg.content.toString())?.data?.id;
      } catch {
        // ignore non-json payload
      }
      origAck(msg, allUpTo);
      if (commandId) {
        acksByCommandId.set(commandId, (acksByCommandId.get(commandId) ?? 0) + 1);
      }
    }) as typeof channel.ack;
    return origSetupChannel(channel, callback);
  };
}

async function startCm3MongoReplicaSet(name: string): Promise<{
  containerId: string;
  baseUri: string;
}> {
  const containerId = docker(
    'run',
    '--detach',
    '--rm',
    '--name',
    name,
    '--label',
    'ao.session=cm3',
    '--publish',
    '127.0.0.1::27017',
    'mongo:7',
    '--replSet',
    'rs0',
    '--bind_ip_all',
  );
  const port = docker('port', containerId, '27017/tcp').split(':').at(-1);
  if (!port) {
    try {
      docker('rm', '--force', containerId);
    } catch {
      // already removed
    }
    throw new Error('Failed to resolve MongoDB port');
  }

  try {
    await until(async () => {
      try {
        const ok = docker(
          'exec',
          containerId,
          'mongosh',
          '--quiet',
          '--eval',
          'db.adminCommand({ ping: 1 }).ok',
        );
        return ok === '1';
      } catch {
        return false;
      }
    }, 60_000);

    docker(
      'exec',
      containerId,
      'mongosh',
      '--quiet',
      '--eval',
      `rs.initiate({ _id: 'rs0', members: [{ _id: 0, host: '127.0.0.1:27017' }] })`,
    );

    await until(async () => {
      try {
        const primary = docker(
          'exec',
          containerId,
          'mongosh',
          '--quiet',
          '--eval',
          'Boolean(db.hello().isWritablePrimary)',
        );
        return primary === 'true';
      } catch {
        return false;
      }
    }, 60_000);
  } catch (error) {
    try {
      docker('rm', '--force', containerId);
    } catch {
      // already removed
    }
    throw error;
  }

  return {
    containerId,
    baseUri: `mongodb://127.0.0.1:${port}/?replicaSet=rs0&directConnection=true`,
  };
}

describe('Command messaging E2E integration (CM3: 2 Nest apps on Mongo rs0 + RabbitMQ)', () => {
  const originalServiceName = process.env.SERVICE_NAME;
  const originalCommandTargets = process.env.RABBITMQ_COMMAND_TARGETS;
  let mongoContainer: string | undefined;
  let rabbitContainer: string | undefined;
  let baseMongoUri: string;
  let rabbitUri: string;
  let amqpConn: amqp.ChannelModel | undefined;
  let amqpChannel: amqp.Channel | undefined;

  beforeAll(async () => {
    const suffix = randomUUID().slice(0, 8);
    const mongo = await startCm3MongoReplicaSet(`cm3-mongo-${suffix}`);
    mongoContainer = mongo.containerId;
    baseMongoUri = mongo.baseUri;

    rabbitContainer = docker(
      'run',
      '--detach',
      '--rm',
      '--name',
      `cm3-rmq-${suffix}`,
      '--label',
      'ao.session=cm3',
      '--env',
      'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit dead_letter_worker_publisher_confirm_timeout 1000',
      '--publish',
      '127.0.0.1::5672',
      'rabbitmq:3.13-management',
    );
    const rabbitPort = docker('port', rabbitContainer, '5672/tcp')
      .split(':')
      .at(-1);
    if (!rabbitPort) {
      throw new Error('Failed to resolve RabbitMQ port');
    }
    rabbitUri = `amqp://127.0.0.1:${rabbitPort}`;

    await until(async () => {
      try {
        const conn = await amqp.connect(rabbitUri, { timeout: 2_000 });
        await conn.close();
        return true;
      } catch {
        return false;
      }
    }, 90_000);

    amqpConn = await amqp.connect(rabbitUri);
    amqpConn.on('error', () => undefined);
    amqpChannel = await amqpConn.createChannel();
    amqpChannel.on('error', () => undefined);
  }, 150_000);

  afterAll(async () => {
    if (originalServiceName === undefined) {
      delete process.env.SERVICE_NAME;
    } else {
      process.env.SERVICE_NAME = originalServiceName;
    }
    if (originalCommandTargets === undefined) {
      delete process.env.RABBITMQ_COMMAND_TARGETS;
    } else {
      process.env.RABBITMQ_COMMAND_TARGETS = originalCommandTargets;
    }
    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();
    let closeTimeout: ReturnType<typeof setTimeout> | undefined;
    try {
      await Promise.race([
        (async () => {
          await amqpChannel?.close().catch(() => undefined);
          await amqpConn?.close().catch(() => undefined);
        })(),
        new Promise<void>((resolve) => {
          closeTimeout = setTimeout(resolve, 2_000);
          closeTimeout.unref?.();
        }),
      ]);
    } finally {
      clearTimeout(closeTimeout);
      for (const cid of [mongoContainer, rabbitContainer]) {
        if (!cid) continue;
        try {
          docker('rm', '--force', cid);
        } catch {
          // already removed
        }
      }
    }
  }, 30_000);

  beforeEach(() => {
    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();
    delete process.env.RABBITMQ_COMMAND_TARGETS;
  });

  it('Scenario 1: delivers command exactly once to B with validated DTO and preserved actor/correlationId', async () => {
    const tag = `s1-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appBQueue = appBService;
    const appBDlq = `${appBQueue}.dlq`;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);
    const businessACol = `orders_${tag}`;
    const businessBCol = `approvals_${tag}`;

    process.env.SERVICE_NAME = appAService;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
        }),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    const received: ConsumedCommandEnvelope<ConsumerCreateApprovalData>[] = [];
    const capturedContexts: Array<ReturnType<typeof RequestContext.current>> = [];
    let appB!: INestApplication;

    process.env.SERVICE_NAME = appBService;

    @Controller()
    class ApprovalCommandsController {
      constructor(private readonly uow: UnitOfWork) {}

      @ConsumedCommand({
        pattern: 'approval.create_request',
        version: 1,
        data: ConsumerCreateApprovalData,
      })
      async handle(
        @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
      ): Promise<void> {
        received.push(cmd);
        capturedContexts.push(RequestContext.current());
        const connB = appB.get<Connection>(getDatabaseConnectionToken());
        await connB.db!.collection(businessBCol).insertOne(
          {
            _id: cmd.data.subjectId as any,
            commandId: cmd.id,
            label: cmd.data.label,
          },
          { session: this.uow.currentSession() },
        );
      }
    }

    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: mongoUriB }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: appBQueue,
          retryDelaysMs: [200, 400],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventConsumeModule.forRoot(),
      ],
      controllers: [ApprovalCommandsController],
    })
    class AppB {}

    appB = await NestFactory.create(AppB, {
      logger: false,
      abortOnError: false,
    });
    await appB.init();
    await startRabbitMQ(appB);

    try {
      const connA = appA.get<Connection>(getDatabaseConnectionToken());
      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      await connA.db!.createCollection(businessACol);
      await connB.db!.createCollection(businessBCol);

      const uowA = appA.get(UnitOfWork);
      const commandBus = appA.get(CommandBus);
      const outboxA = connA.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);
      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);

      const subjectId = randomUUID();
      let sentCmd!: CreateApprovalRequestCommand;
      process.env.SERVICE_NAME = appAService;
      await RequestContext.run(
        {
          requestId: 'corr-cm3-s1',
          actor: { type: 'user', id: 'user-alice' },
        },
        async () => {
          await uowA.run(async () => {
            await connA.db!.collection(businessACol).insertOne(
              { _id: subjectId as any, status: 'pending_approval' },
              { session: uowA.currentSession() },
            );
            sentCmd = new CreateApprovalRequestCommand({
              subjectId,
              label: 'Approve Q4 Budget',
              extraSenderField: 'must-be-stripped',
            });
            commandBus.send(sentCmd);
          });
        },
      );

      await until(async () => {
        const inboxDoc = await inboxB.findOne({
          _id: `${appBService}:${sentCmd.id}`,
        });
        const outboxDoc = await outboxA.findOne({ _id: sentCmd.id });
        return inboxDoc && outboxDoc?.status === 'published';
      });

      expect(received).toHaveLength(1);
      const got = received[0]!;
      expect(got.data).toBeInstanceOf(ConsumerCreateApprovalData);
      expect(got.data.subjectId).toBe(subjectId);
      expect(got.data.label).toBe('Approve Q4 Budget');
      expect(Object.hasOwn(got.data, 'extraSenderField')).toBe(false);
      expect(got.actor).toEqual({ type: 'user', id: 'user-alice' });
      expect(got.correlationId).toBe('corr-cm3-s1');
      expect(got.source).toBe(appAService);
      expect(got.target).toBe(appBService);
      expect(got.pattern).toBe('approval.create_request');
      expect(got.version).toBe(1);
      expect(capturedContexts[0]).toMatchObject({
        requestId: 'corr-cm3-s1',
        causationId: sentCmd.id,
        actor: { type: 'user', id: 'user-alice' },
      });

      expect(
        await connA.db!.collection(businessACol).countDocuments({ _id: subjectId as any }),
      ).toBe(1);
      expect(
        await connB.db!.collection(businessBCol).countDocuments({ _id: subjectId as any }),
      ).toBe(1);
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${sentCmd.id}` }),
      ).toBe(1);
      const outboxRow = await outboxA.findOne({ _id: sentCmd.id });
      expect(outboxRow).toMatchObject({
        kind: 'command',
        destination: appBQueue,
        status: 'published',
        lastError: null,
      });
      expect(await amqpChannel!.get(appBDlq, { noAck: true })).toBe(false);
    } finally {
      await appB.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
    }
  }, 40_000);

  it('Scenario 2: rollback in A prevents command from reaching B', async () => {
    const tag = `s2-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appBQueue = appBService;
    const appBDlq = `${appBQueue}.dlq`;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);
    const businessACol = `orders_${tag}`;
    const businessBCol = `approvals_${tag}`;

    process.env.SERVICE_NAME = appAService;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
        }),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    const receivedIds: string[] = [];
    let appB!: INestApplication;

    process.env.SERVICE_NAME = appBService;

    @Controller()
    class ApprovalCommandsController {
      constructor(private readonly uow: UnitOfWork) {}

      @ConsumedCommand({
        pattern: 'approval.create_request',
        version: 1,
        data: ConsumerCreateApprovalData,
      })
      async handle(
        @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
      ): Promise<void> {
        receivedIds.push(cmd.id);
        const connB = appB.get<Connection>(getDatabaseConnectionToken());
        await connB.db!.collection(businessBCol).insertOne(
          { _id: cmd.data.subjectId as any, commandId: cmd.id },
          { session: this.uow.currentSession() },
        );
      }
    }

    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: mongoUriB }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: appBQueue,
          retryDelaysMs: [200, 400],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventConsumeModule.forRoot(),
      ],
      controllers: [ApprovalCommandsController],
    })
    class AppB {}

    appB = await NestFactory.create(AppB, {
      logger: false,
      abortOnError: false,
    });
    await appB.init();
    await startRabbitMQ(appB);

    try {
      const connA = appA.get<Connection>(getDatabaseConnectionToken());
      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      await connA.db!.createCollection(businessACol);
      await connB.db!.createCollection(businessBCol);

      const uowA = appA.get(UnitOfWork);
      const commandBus = appA.get(CommandBus);
      const outboxA = connA.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);
      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);

      const rollbackSubjectId = randomUUID();
      let rollbackCmd!: CreateApprovalRequestCommand;
      process.env.SERVICE_NAME = appAService;
      await expect(
        uowA.run(async () => {
          await connA.db!.collection(businessACol).insertOne(
            { _id: rollbackSubjectId as any },
            { session: uowA.currentSession() },
          );
          rollbackCmd = new CreateApprovalRequestCommand({
            subjectId: rollbackSubjectId,
            label: 'Rolled Back',
            extraSenderField: 'x',
          });
          commandBus.send(rollbackCmd);
          throw new Error('rollback-a');
        }),
      ).rejects.toThrow('rollback-a');

      expect(
        await connA.db!
          .collection(businessACol)
          .countDocuments({ _id: rollbackSubjectId as any }),
      ).toBe(0);
      expect(await outboxA.countDocuments({ _id: rollbackCmd.id })).toBe(0);

      // Fence command ensures relay ticks have flushed before asserting absence at B.
      const fenceSubjectId = randomUUID();
      let fenceCmd!: CreateApprovalRequestCommand;
      await uowA.run(async () => {
        fenceCmd = new CreateApprovalRequestCommand({
          subjectId: fenceSubjectId,
          label: 'Fence',
          extraSenderField: 'ok',
        });
        commandBus.send(fenceCmd);
      });
      await until(async () =>
        inboxB.findOne({ _id: `${appBService}:${fenceCmd.id}` }),
      );
      await delay(150);

      expect(receivedIds).toEqual([fenceCmd.id]);
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${rollbackCmd.id}` }),
      ).toBe(0);
      expect(
        await connB.db!
          .collection(businessBCol)
          .countDocuments({ _id: rollbackSubjectId as any }),
      ).toBe(0);
      expect(await amqpChannel!.get(appBDlq, { noAck: true })).toBe(false);
    } finally {
      await appB.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
    }
  }, 40_000);

  it('Scenario 3: missing B queue with the event exchange name keeps command in outbox as unroutable while events keep publishing, then delivers once B starts', async () => {
    const tag = `s3-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appBQueue = exchange;
    const appBDlq = `${appBQueue}.dlq`;
    const eventObserverQueue = `observer.s3.${tag}`;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);
    const businessBCol = `approvals_${tag}`;

    process.env.SERVICE_NAME = appAService;
    process.env.RABBITMQ_COMMAND_TARGETS = `${appBService}=${appBQueue}`;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: SenderTaskCompletedData,
    })
    class TaskCompletedEvent extends BaseEvent<SenderTaskCompletedData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: {
            intervalMs: 40,
            batchSize: 10,
            leaseMs: 5_000,
            baseBackoffMs: 100,
            maxBackoffMs: 250,
          },
        }),
        EventPublishModule.forFeature([TaskCompletedEvent]),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
    await amqpChannel!.assertQueue(eventObserverQueue, { durable: true });
    await amqpChannel!.bindQueue(
      eventObserverQueue,
      exchange,
      'task.completed',
    );

    let appB: INestApplication | undefined;
    try {
      const connA = appA.get<Connection>(getDatabaseConnectionToken());
      const uowA = appA.get(UnitOfWork);
      const commandBus = appA.get(CommandBus);
      const eventBus = appA.get(EventBus);
      const outboxA = connA.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);

      const subjectId = randomUUID();
      let blockedCmd!: CreateApprovalRequestCommand;
      process.env.SERVICE_NAME = appAService;
      await uowA.run(async () => {
        blockedCmd = new CreateApprovalRequestCommand({
          subjectId,
          label: 'Waiting for B',
          extraSenderField: 'strip-me',
        });
        commandBus.send(blockedCmd);
      });

      const failedRow = await until(async () => {
        const doc = await outboxA.findOne({ _id: blockedCmd.id });
        return doc && doc.attempts >= 2 ? doc : false;
      }, 15_000);

      expect(failedRow.status).toBe('pending');
      expect(failedRow.kind).toBe('command');
      expect(failedRow.destination).toBe(appBQueue);
      expect(failedRow.attempts).toBeGreaterThanOrEqual(2);
      expect(failedRow.lastError).toMatchObject({
        name: 'UnroutableCommandError',
        code: 'UNROUTABLE',
        category: 'unroutable',
      });
      expect(failedRow.lastError?.attempt).toBeGreaterThanOrEqual(2);
      expect(typeof failedRow.lastError?.fingerprint).toBe('string');

      // While command destination appBQueue is down/unroutable, events on exchange still publish.
      const taskId = randomUUID();
      let taskEvent!: TaskCompletedEvent;
      await uowA.run(async () => {
        taskEvent = new TaskCompletedEvent({
          taskId,
          title: 'Healthy Event Partition',
        });
        eventBus.publish(taskEvent);
      });

      const observedEventMsg = await until(
        () => amqpChannel!.get(eventObserverQueue, { noAck: true }),
        10_000,
      );
      const eventPacket = JSON.parse(observedEventMsg.content.toString());
      expect(eventPacket.data.id).toBe(taskEvent.id);

      await until(async () => {
        const evDoc = await outboxA.findOne({ _id: taskEvent.id });
        return evDoc?.status === 'published';
      });
      const stillPendingCmd = await outboxA.findOne({ _id: blockedCmd.id });
      expect(stillPendingCmd?.status).toBe('pending');

      // Now boot App B, declaring appBQueue.
      resetDecoratedOutgoingCommands();
      resetDecoratedIntegrationEvents();
      delete process.env.RABBITMQ_COMMAND_TARGETS;
      process.env.SERVICE_NAME = appBService;

      const delivered: ConsumedCommandEnvelope<ConsumerCreateApprovalData>[] = [];

      @Controller()
      class ApprovalCommandsController {
        constructor(private readonly uow: UnitOfWork) {}

        @ConsumedCommand({
          pattern: 'approval.create_request',
          version: 1,
          data: ConsumerCreateApprovalData,
        })
        async handle(
          @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
        ): Promise<void> {
          delivered.push(cmd);
          const connB = appB!.get<Connection>(getDatabaseConnectionToken());
          await connB.db!.collection(businessBCol).insertOne(
            { _id: cmd.data.subjectId as any, commandId: cmd.id },
            { session: this.uow.currentSession() },
          );
        }
      }

      @Module({
        imports: [
          DatabaseModule.forRoot({ uri: mongoUriB }),
          RabbitMQModule.forRoot({
            uri: rabbitUri,
            queue: appBQueue,
            retryDelaysMs: [200, 400],
            startupTimeoutMs: 5_000,
            timeoutMs: 3_000,
          }),
          EventConsumeModule.forRoot(),
        ],
        controllers: [ApprovalCommandsController],
      })
      class AppB {}

      appB = await NestFactory.create(AppB, {
        logger: false,
        abortOnError: false,
      });
      await appB.init();
      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      await connB.db!.createCollection(businessBCol);
      await startRabbitMQ(appB);

      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);
      await until(async () => {
        const inboxDoc = await inboxB.findOne({
          _id: `${appBService}:${blockedCmd.id}`,
        });
        const outboxDoc = await outboxA.findOne({ _id: blockedCmd.id });
        return inboxDoc && outboxDoc?.status === 'published';
      }, 15_000);

      expect(delivered).toHaveLength(1);
      expect(delivered[0]!.id).toBe(blockedCmd.id);
      expect(delivered[0]!.target).toBe(appBService);
      expect(delivered[0]!.data).toBeInstanceOf(ConsumerCreateApprovalData);
      expect(delivered[0]!.data.subjectId).toBe(subjectId);
      const publishedRow = await outboxA.findOne({ _id: blockedCmd.id });
      expect(publishedRow?.lastError).toBeNull();
      expect(
        await connB.db!
          .collection(businessBCol)
          .countDocuments({ _id: subjectId as any }),
      ).toBe(1);
      expect(await amqpChannel!.get(appBDlq, { noAck: true })).toBe(false);
    } finally {
      await appB?.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
      await amqpChannel!.deleteQueue(eventObserverQueue).catch(() => undefined);
    }
  }, 45_000);

  it('Scenario 4: duplicate delivery of the same command executes handler once', async () => {
    const tag = `s4-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appBQueue = appBService;
    const appBDlq = `${appBQueue}.dlq`;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);
    const businessBCol = `approvals_${tag}`;

    process.env.SERVICE_NAME = appAService;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
        }),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    const callsByCommandId = new Map<string, number>();
    const acksByCommandId = new Map<string, number>();
    let appB!: INestApplication;

    process.env.SERVICE_NAME = appBService;

    @Controller()
    class ApprovalCommandsController {
      constructor(private readonly uow: UnitOfWork) {}

      @ConsumedCommand({
        pattern: 'approval.create_request',
        version: 1,
        data: ConsumerCreateApprovalData,
      })
      async handle(
        @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
      ): Promise<void> {
        callsByCommandId.set(cmd.id, (callsByCommandId.get(cmd.id) ?? 0) + 1);
        const connB = appB.get<Connection>(getDatabaseConnectionToken());
        await connB.db!.collection(businessBCol).insertOne(
          { _id: `${cmd.id}:${callsByCommandId.get(cmd.id)}` as any, commandId: cmd.id },
          { session: this.uow.currentSession() },
        );
      }
    }

    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: mongoUriB }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: appBQueue,
          retryDelaysMs: [200, 400],
          prefetch: 4,
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventConsumeModule.forRoot(),
      ],
      controllers: [ApprovalCommandsController],
    })
    class AppB {}

    appB = await NestFactory.create(AppB, {
      logger: false,
      abortOnError: false,
    });
    await appB.init();
    instrumentChannelAcks(appB, acksByCommandId);
    await startRabbitMQ(appB);

    try {
      const connA = appA.get<Connection>(getDatabaseConnectionToken());
      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      await connB.db!.createCollection(businessBCol);

      const uowA = appA.get(UnitOfWork);
      const commandBus = appA.get(CommandBus);
      const pubRabbit = appA.get(RabbitMQService);
      const outboxA = connA.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);
      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);

      // 4a. Sequential duplicate delivery
      const seqSubjectId = randomUUID();
      let seqCmd!: CreateApprovalRequestCommand;
      process.env.SERVICE_NAME = appAService;
      await uowA.run(async () => {
        seqCmd = new CreateApprovalRequestCommand({
          subjectId: seqSubjectId,
          label: 'Seq Duplicate',
          extraSenderField: 'x',
        });
        commandBus.send(seqCmd);
      });

      await until(
        async () =>
          (acksByCommandId.get(seqCmd.id) ?? 0) === 1 &&
          (await inboxB.findOne({ _id: `${appBService}:${seqCmd.id}` })),
      );
      const outboxRow = await outboxA.findOne({ _id: seqCmd.id });
      await pubRabbit.publishCommand(outboxRow!.envelope as RmqCommand, {
        queue: appBQueue,
      });
      await until(() => (acksByCommandId.get(seqCmd.id) ?? 0) === 2);

      expect(callsByCommandId.get(seqCmd.id)).toBe(1);
      expect(
        await connB.db!.collection(businessBCol).countDocuments({ commandId: seqCmd.id }),
      ).toBe(1);
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${seqCmd.id}` }),
      ).toBe(1);
      expect(await amqpChannel!.get(appBDlq, { noAck: true })).toBe(false);

      // 4b. Concurrent duplicate delivery
      const concCmdId = randomUUID();
      const concWire: RmqCommand = {
        id: concCmdId,
        pattern: 'approval.create_request',
        version: 1,
        source: appAService,
        target: appBService,
        occurredAt: new Date().toISOString(),
        correlationId: `corr-${concCmdId}`,
        actor: { type: 'user', id: 'user-dup' },
        data: { subjectId: randomUUID(), label: 'Concurrent Duplicate' },
      };
      await Promise.all([
        pubRabbit.publishCommand(concWire, { queue: appBQueue }),
        pubRabbit.publishCommand(concWire, { queue: appBQueue }),
      ]);
      await until(() => (acksByCommandId.get(concCmdId) ?? 0) === 2);

      expect(callsByCommandId.get(concCmdId)).toBe(1);
      expect(
        await connB.db!.collection(businessBCol).countDocuments({ commandId: concCmdId }),
      ).toBe(1);
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${concCmdId}` }),
      ).toBe(1);
      expect(await amqpChannel!.get(appBDlq, { noAck: true })).toBe(false);
    } finally {
      await appB.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
    }
  }, 40_000);

  it('Scenario 5: bad data, wrong version, and unregistered pattern at B go to DLQ immediately with no retry', async () => {
    const tag = `s5-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appBQueue = appBService;
    const appBDlq = `${appBQueue}.dlq`;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);

    process.env.SERVICE_NAME = appAService;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
        }),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    const handlerCalls: string[] = [];
    process.env.SERVICE_NAME = appBService;

    @Controller()
    class ApprovalCommandsController {
      @ConsumedCommand({
        pattern: 'approval.create_request',
        version: 1,
        data: ConsumerCreateApprovalData,
      })
      async handle(
        @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
      ): Promise<void> {
        handlerCalls.push(cmd.id);
      }
    }

    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: mongoUriB }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: appBQueue,
          retryDelaysMs: [200, 400],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventConsumeModule.forRoot(),
      ],
      controllers: [ApprovalCommandsController],
    })
    class AppB {}

    const appB = await NestFactory.create(AppB, {
      logger: false,
      abortOnError: false,
    });
    await appB.init();
    await startRabbitMQ(appB);

    try {
      const pubRabbit = appA.get(RabbitMQService);
      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);

      // 5a. Bad data
      const badDataId = randomUUID();
      await pubRabbit.publishCommand(
        {
          id: badDataId,
          pattern: 'approval.create_request',
          version: 1,
          source: appAService,
          target: appBService,
          occurredAt: new Date().toISOString(),
          correlationId: `corr-${badDataId}`,
          actor: { type: 'user', id: 'user-bad-data' },
          data: { subjectId: 'not-a-uuid', label: 123 },
        },
        { queue: appBQueue },
      );
      const deadBadData = await until(() =>
        amqpChannel!.get(appBDlq, { noAck: true }),
      );
      expect(JSON.parse(deadBadData.content.toString()).data.id).toBe(badDataId);
      expect(deadBadData.properties.headers?.['x-failure-reason']).toBe(
        'non-retryable',
      );
      expect(deadBadData.properties.headers?.['x-retry-count']).toBe(0);
      expect(deadBadData.properties.headers?.['x-death']).toBeUndefined();
      expect(
        Object.keys(
          JSON.parse(String(deadBadData.properties.headers?.['x-error'])),
        ).sort(),
      ).toEqual(['category', 'code', 'fingerprint', 'name']);
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${badDataId}` }),
      ).toBe(0);

      // 5b. Wrong version
      const wrongVerId = randomUUID();
      await pubRabbit.publishCommand(
        {
          id: wrongVerId,
          pattern: 'approval.create_request',
          version: 2,
          source: appAService,
          target: appBService,
          occurredAt: new Date().toISOString(),
          correlationId: `corr-${wrongVerId}`,
          actor: { type: 'user', id: 'user-wrong-ver' },
          data: { subjectId: randomUUID(), label: 'Valid DTO, wrong version' },
        },
        { queue: appBQueue },
      );
      const deadWrongVer = await until(() =>
        amqpChannel!.get(appBDlq, { noAck: true }),
      );
      expect(JSON.parse(deadWrongVer.content.toString()).data.id).toBe(
        wrongVerId,
      );
      expect(deadWrongVer.properties.headers?.['x-failure-reason']).toBe(
        'non-retryable',
      );
      expect(deadWrongVer.properties.headers?.['x-retry-count']).toBe(0);
      expect(deadWrongVer.properties.headers?.['x-death']).toBeUndefined();
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${wrongVerId}` }),
      ).toBe(0);

      // 5c. Unregistered pattern
      const unregId = randomUUID();
      await pubRabbit.publishCommand(
        {
          id: unregId,
          pattern: 'approval.unregistered_action',
          version: 1,
          source: appAService,
          target: appBService,
          occurredAt: new Date().toISOString(),
          correlationId: `corr-${unregId}`,
          actor: { type: 'user', id: 'user-unreg' },
          data: { subjectId: randomUUID(), label: 'Unknown Pattern' },
        },
        { queue: appBQueue },
      );
      const deadUnreg = await until(() =>
        amqpChannel!.get(appBDlq, { noAck: true }),
      );
      expect(JSON.parse(deadUnreg.content.toString()).data.id).toBe(unregId);
      expect(deadUnreg.properties.headers?.['x-failure-reason']).toBe(
        'invalid-command',
      );
      expect(deadUnreg.properties.headers?.['x-retry-count']).toBe(0);
      expect(deadUnreg.properties.headers?.['x-death']).toBeUndefined();
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${unregId}` }),
      ).toBe(0);

      expect(handlerCalls).toEqual([]);
    } finally {
      await appB.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
    }
  }, 40_000);

  it('Scenario 6: transient handler failures twice go through retry tiers then succeed', async () => {
    const tag = `s6-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appBQueue = appBService;
    const appBDlq = `${appBQueue}.dlq`;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);
    const businessBCol = `approvals_${tag}`;

    process.env.SERVICE_NAME = appAService;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
        }),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    const attemptsByCommandId = new Map<string, number>();
    const headersByCommandId = new Map<string, Array<Record<string, unknown>>>();
    let appB!: INestApplication;

    process.env.SERVICE_NAME = appBService;

    @Controller()
    class ApprovalCommandsController {
      constructor(private readonly uow: UnitOfWork) {}

      @ConsumedCommand({
        pattern: 'approval.create_request',
        version: 1,
        data: ConsumerCreateApprovalData,
      })
      async handle(
        @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
        @Ctx() ctx: RmqContext,
      ): Promise<void> {
        const msg = ctx.getMessage() as amqp.ConsumeMessage;
        const attempt = (attemptsByCommandId.get(cmd.id) ?? 0) + 1;
        attemptsByCommandId.set(cmd.id, attempt);
        headersByCommandId.set(cmd.id, [
          ...(headersByCommandId.get(cmd.id) ?? []),
          { ...msg.properties.headers },
        ]);

        const connB = appB.get<Connection>(getDatabaseConnectionToken());
        await connB.db!.collection(businessBCol).insertOne(
          { _id: `${cmd.id}:${attempt}` as any, commandId: cmd.id, attempt },
          { session: this.uow.currentSession() },
        );

        if (attempt <= 2) {
          throw new Error(`transient-failure-${attempt}`);
        }
      }
    }

    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: mongoUriB }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: appBQueue,
          retryDelaysMs: [200, 400, 800],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventConsumeModule.forRoot(),
      ],
      controllers: [ApprovalCommandsController],
    })
    class AppB {}

    appB = await NestFactory.create(AppB, {
      logger: false,
      abortOnError: false,
    });
    await appB.init();
    await startRabbitMQ(appB);

    try {
      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      await connB.db!.createCollection(businessBCol);

      const uowA = appA.get(UnitOfWork);
      const commandBus = appA.get(CommandBus);
      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);

      let retryCmd!: CreateApprovalRequestCommand;
      process.env.SERVICE_NAME = appAService;
      await uowA.run(async () => {
        retryCmd = new CreateApprovalRequestCommand({
          subjectId: randomUUID(),
          label: 'Retry Twice Then Succeed',
          extraSenderField: 'x',
        });
        commandBus.send(retryCmd);
      });

      await until(
        async () => inboxB.findOne({ _id: `${appBService}:${retryCmd.id}` }),
        15_000,
      );

      expect(attemptsByCommandId.get(retryCmd.id)).toBe(3);
      const deliveryHeaders = headersByCommandId.get(retryCmd.id)!;
      expect(deliveryHeaders).toHaveLength(3);
      expect(deliveryHeaders[0]!['x-retry-count']).toBeUndefined();
      expect(deliveryHeaders[1]!['x-retry-count']).toBe(1);
      expect(deliveryHeaders[2]!['x-retry-count']).toBe(2);

      const businessDocs = await connB.db!
        .collection(businessBCol)
        .find({ commandId: retryCmd.id })
        .toArray();
      expect(businessDocs).toHaveLength(1);
      expect(businessDocs[0]!.attempt).toBe(3);
      expect(await amqpChannel!.get(appBDlq, { noAck: true })).toBe(false);
    } finally {
      await appB.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
    }
  }, 40_000);

  it('Scenario 7: commands never reach a #-bound watcher queue, @AnyEvent, or @ConsumedAnyEvent handlers', async () => {
    const tag = `s7-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appCService = `w-watcher-${tag}`;
    const appBQueue = appBService;
    const appBDlq = `${appBQueue}.dlq`;
    const watcherQueue = `${appCService}.q`;
    const watcherDlq = `${watcherQueue}.dlq`;
    const rawHashQueue = `raw.hash.${tag}`;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);

    process.env.SERVICE_NAME = appAService;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: SenderTaskCompletedData,
    })
    class TaskCompletedEvent extends BaseEvent<SenderTaskCompletedData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
        }),
        EventPublishModule.forFeature([TaskCompletedEvent]),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    const bCommandIds: string[] = [];
    const bConsumedAnyEvents: ConsumedEnvelope<Record<string, unknown>>[] = [];
    process.env.SERVICE_NAME = appBService;

    @Controller()
    class AppBController {
      @ConsumedCommand({
        pattern: 'approval.create_request',
        version: 1,
        data: ConsumerCreateApprovalData,
      })
      async handleCommand(
        @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
      ): Promise<void> {
        bCommandIds.push(cmd.id);
      }

      @ConsumedAnyEvent()
      async handleAnyEvent(
        @Payload() event: ConsumedEnvelope<Record<string, unknown>>,
      ): Promise<void> {
        bConsumedAnyEvents.push(event);
      }
    }

    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: mongoUriB }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: appBQueue,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventConsumeModule.forRoot(),
      ],
      controllers: [AppBController],
    })
    class AppB {}

    const appB = await NestFactory.create(AppB, {
      logger: false,
      abortOnError: false,
    });
    await appB.init();
    await startRabbitMQ(appB);

    const cAnyEvents: RmqEvent[] = [];

    @Controller()
    class WatcherController {
      @AnyEvent()
      async onAny(@Payload() event: RmqEvent): Promise<void> {
        cAnyEvents.push(event);
      }
    }

    @Module({
      imports: [
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: watcherQueue,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
      ],
      controllers: [WatcherController],
    })
    class AppC {}

    const appC = await NestFactory.create(AppC, {
      logger: false,
      abortOnError: false,
    });
    await appC.init();
    await startRabbitMQ(appC);

    try {
      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.bindQueue(appBQueue, exchange, 'task.completed');
      await amqpChannel!.bindQueue(watcherQueue, exchange, '#');
      await amqpChannel!.assertQueue(rawHashQueue, { durable: true });
      await amqpChannel!.bindQueue(rawHashQueue, exchange, '#');

      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);
      const uowA = appA.get(UnitOfWork);
      const commandBus = appA.get(CommandBus);
      const eventBus = appA.get(EventBus);
      const pubRabbit = appA.get(RabbitMQService);

      // 7a. Send registered command to B via outbox
      let sentCmd!: CreateApprovalRequestCommand;
      process.env.SERVICE_NAME = appAService;
      await uowA.run(async () => {
        sentCmd = new CreateApprovalRequestCommand({
          subjectId: randomUUID(),
          label: 'Command Isolation',
          extraSenderField: 'x',
        });
        commandBus.send(sentCmd);
      });

      await until(async () =>
        inboxB.findOne({ _id: `${appBService}:${sentCmd.id}` }),
      );
      await delay(200);

      expect(bCommandIds).toEqual([sentCmd.id]);
      expect(bConsumedAnyEvents).toHaveLength(0);
      expect(cAnyEvents).toHaveLength(0);
      expect(await amqpChannel!.get(rawHashQueue, { noAck: true })).toBe(false);

      // 7b. Unregistered command delivered directly to B (has @ConsumedAnyEvent) and C (has @AnyEvent)
      // must go straight to invalid-command DLQ without invoking catch-all event handlers.
      const unregBId = randomUUID();
      const unregCId = randomUUID();
      await Promise.all([
        pubRabbit.publishCommand(
          {
            id: unregBId,
            pattern: 'approval.unregistered_watch',
            version: 1,
            source: appAService,
            target: appBService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${unregBId}`,
            actor: { type: 'user', id: 'user-watch' },
            data: { any: true },
          },
          { queue: appBQueue },
        ),
        pubRabbit.publishCommand(
          {
            id: unregCId,
            pattern: 'approval.unregistered_watch',
            version: 1,
            source: appAService,
            target: appCService,
            occurredAt: new Date().toISOString(),
            correlationId: `corr-${unregCId}`,
            actor: { type: 'user', id: 'user-watch' },
            data: { any: true },
          },
          { queue: watcherQueue },
        ),
      ]);

      const deadB = await until(() => amqpChannel!.get(appBDlq, { noAck: true }));
      const deadC = await until(() =>
        amqpChannel!.get(watcherDlq, { noAck: true }),
      );
      expect(deadB.properties.headers?.['x-failure-reason']).toBe(
        'invalid-command',
      );
      expect(deadC.properties.headers?.['x-failure-reason']).toBe(
        'invalid-command',
      );
      expect(bConsumedAnyEvents).toHaveLength(0);
      expect(cAnyEvents).toHaveLength(0);
      expect(await amqpChannel!.get(rawHashQueue, { noAck: true })).toBe(false);

      // 7c. Positive control: event reaches #-bound queue, @AnyEvent, and @ConsumedAnyEvent
      let ev!: TaskCompletedEvent;
      await uowA.run(async () => {
        ev = new TaskCompletedEvent({
          taskId: randomUUID(),
          title: 'Event Still Routed',
        });
        eventBus.publish(ev);
      });

      const rawMsg = await until(() =>
        amqpChannel!.get(rawHashQueue, { noAck: true }),
      );
      expect(JSON.parse(rawMsg.content.toString()).data.id).toBe(ev.id);
      await until(() => bConsumedAnyEvents.length === 1);
      await until(() => cAnyEvents.length === 1);

      expect(bConsumedAnyEvents.map((e) => e.id)).toEqual([ev.id]);
      expect(cAnyEvents.map((e) => e.id)).toEqual([ev.id]);
    } finally {
      await appC.close().catch(() => undefined);
      await appB.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
      await amqpChannel!.deleteQueue(rawHashQueue).catch(() => undefined);
    }
  }, 45_000);

  it('Scenario 8: send outside transaction throws immediately; unawaited send inside transaction is not lost', async () => {
    const tag = `s8-${randomUUID().slice(0, 8)}`;
    const exchange = `pm.events.${tag}`;
    const appAService = `w-sender-${tag}`;
    const appBService = `w-approval-${tag}`;
    const appBQueue = appBService;
    const mongoUriA = withDatabaseName(baseMongoUri, `cm3_${tag}_a`);
    const mongoUriB = withDatabaseName(baseMongoUri, `cm3_${tag}_b`);
    const businessACol = `orders_${tag}`;
    const businessBCol = `approvals_${tag}`;

    process.env.SERVICE_NAME = appAService;

    @OutgoingCommand({
      target: appBService,
      pattern: 'approval.create_request',
      version: 1,
      data: SenderCreateApprovalData,
    })
    class CreateApprovalRequestCommand extends BaseCommand<SenderCreateApprovalData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        DatabaseModule.forRoot({ uri: mongoUriA }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: `${appAService}.q`,
          exchange,
          retryDelaysMs: [],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventPublishModule.forRoot({
          exchange,
          relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
        }),
        CommandPublishModule.forFeature([CreateApprovalRequestCommand]),
      ],
    })
    class AppA {}

    const appA = await NestFactory.create(AppA, {
      logger: false,
      abortOnError: false,
    });
    await appA.init();

    resetDecoratedOutgoingCommands();
    resetDecoratedIntegrationEvents();

    const receivedIds: string[] = [];
    let appB!: INestApplication;

    process.env.SERVICE_NAME = appBService;

    @Controller()
    class ApprovalCommandsController {
      constructor(private readonly uow: UnitOfWork) {}

      @ConsumedCommand({
        pattern: 'approval.create_request',
        version: 1,
        data: ConsumerCreateApprovalData,
      })
      async handle(
        @Payload() cmd: ConsumedCommandEnvelope<ConsumerCreateApprovalData>,
      ): Promise<void> {
        receivedIds.push(cmd.id);
        const connB = appB.get<Connection>(getDatabaseConnectionToken());
        await connB.db!.collection(businessBCol).insertOne(
          { _id: cmd.data.subjectId as any, commandId: cmd.id },
          { session: this.uow.currentSession() },
        );
      }
    }

    @Module({
      imports: [
        DatabaseModule.forRoot({ uri: mongoUriB }),
        RabbitMQModule.forRoot({
          uri: rabbitUri,
          queue: appBQueue,
          retryDelaysMs: [200, 400],
          startupTimeoutMs: 5_000,
          timeoutMs: 3_000,
        }),
        EventConsumeModule.forRoot(),
      ],
      controllers: [ApprovalCommandsController],
    })
    class AppB {}

    appB = await NestFactory.create(AppB, {
      logger: false,
      abortOnError: false,
    });
    await appB.init();
    await startRabbitMQ(appB);

    try {
      const connA = appA.get<Connection>(getDatabaseConnectionToken());
      const connB = appB.get<Connection>(getDatabaseConnectionToken());
      await connA.db!.createCollection(businessACol);
      await connB.db!.createCollection(businessBCol);

      const uowA = appA.get(UnitOfWork);
      const commandBus = appA.get(CommandBus);
      const outboxA = connA.db!.collection<OutboxRecord>(OUTBOX_COLLECTION);
      const inboxB = connB.db!.collection<InboxRecord>(INBOX_COLLECTION);

      // 8a. Outside transaction throws synchronously and leaves outbox untouched
      process.env.SERVICE_NAME = appAService;
      const outsideCmd = new CreateApprovalRequestCommand({
        subjectId: randomUUID(),
        label: 'Outside Tx',
        extraSenderField: 'x',
      });
      expect(() => commandBus.send(outsideCmd)).toThrow(
        CommandOutsideTransactionError,
  CommandValidationError,
      );
      expect(await outboxA.countDocuments({ _id: outsideCmd.id })).toBe(0);

      const invalidSubjectId = randomUUID();
      let invalidCmd!: CreateApprovalRequestCommand;
      await expect(RequestContext.run({ causationId: 'cause' }, () => uowA.run(async () => {
        await connA.db!.collection(businessACol).insertOne(
          { _id: invalidSubjectId as any }, { session: uowA.currentSession() },
        );
        invalidCmd = new CreateApprovalRequestCommand({
          subjectId: invalidSubjectId, label: 'Invalid context', extraSenderField: 'x',
        });
        commandBus.send(invalidCmd);
      }))).rejects.toBeInstanceOf(CommandValidationError);
      expect(await outboxA.countDocuments({ _id: invalidCmd.id })).toBe(0);
      expect(await connA.db!.collection(businessACol).countDocuments({ _id: invalidSubjectId as any })).toBe(0);

      // 8b. Unawaited synchronous send inside uow.run still commits and delivers
      const unawaitedSubjectId = randomUUID();
      let unawaitedCmd!: CreateApprovalRequestCommand;
      await uowA.run(async () => {
        await connA.db!.collection(businessACol).insertOne(
          { _id: unawaitedSubjectId as any },
          { session: uowA.currentSession() },
        );
        unawaitedCmd = new CreateApprovalRequestCommand({
          subjectId: unawaitedSubjectId,
          label: 'Unawaited Inside Tx',
          extraSenderField: 'x',
        });
        commandBus.send(unawaitedCmd);
      });

      await until(async () => {
        const inboxDoc = await inboxB.findOne({
          _id: `${appBService}:${unawaitedCmd.id}`,
        });
        const outboxDoc = await outboxA.findOne({ _id: unawaitedCmd.id });
        return inboxDoc && outboxDoc?.status === 'published';
      });

      expect(receivedIds).toEqual([unawaitedCmd.id]);
      expect(
        await inboxB.countDocuments({ _id: `${appBService}:${outsideCmd.id}` }),
      ).toBe(0);
      expect(
        await connA.db!
          .collection(businessACol)
          .countDocuments({ _id: unawaitedSubjectId as any }),
      ).toBe(1);
      expect(
        await connB.db!
          .collection(businessBCol)
          .countDocuments({ _id: unawaitedSubjectId as any }),
      ).toBe(1);
    } finally {
      await appB.close().catch(() => undefined);
      await appA.close().catch(() => undefined);
    }
  }, 40_000);
});

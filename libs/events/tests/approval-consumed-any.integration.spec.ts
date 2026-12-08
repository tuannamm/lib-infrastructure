import 'reflect-metadata';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { Controller, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule, EventBus } from '@nestjs/cqrs';
import { Payload } from '@nestjs/microservices';
import * as amqp from 'amqplib';
import { IsArray, IsNotEmpty, IsOptional, IsString, IsUUID } from 'class-validator';
import type { Connection } from 'mongoose';
import {
  findApprovalBlockIssues,
  RequestContext,
  type ActivityBlock,
  type ApprovalBlock,
} from '@lib-infrastructure/core';
import {
  DatabaseModule,
  UnitOfWork,
  getDatabaseConnectionToken,
} from '@lib-infrastructure/database';
import {
  NonRetryableError,
  RabbitMQModule,
  RabbitMQService,
  startRabbitMQ,
  type RmqEvent,
} from '@lib-infrastructure/rabbitmq';
import {
  BaseEvent,
  ConsumedAnyEvent,
  ConsumedEvent,
  EventConsumeModule,
  EventPublishModule,
  INBOX_COLLECTION,
  IntegrationEvent,
  resetDecoratedIntegrationEvents,
  type ConsumedEnvelope,
  type InboxRecord,
} from '../src';

class TimesheetSubmittedData {
  @IsUUID('4')
  timesheetId!: string;

  @IsString()
  @IsNotEmpty()
  label!: string;

  @IsUUID('4')
  projectId!: string;

  @IsString()
  @IsNotEmpty()
  projectName!: string;

  @IsArray()
  @IsString({ each: true })
  approvers!: string[];

  @IsOptional()
  @IsString()
  mode?: string;
}

class ExactTaskData {
  @IsUUID('4')
  taskId!: string;
}

class ApprovalApprovedData {
  @IsUUID('4')
  requestId!: string;

  @IsString()
  @IsNotEmpty()
  subjectId!: string;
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

async function startNamedMongoReplicaSet(name: string): Promise<{
  containerId: string;
  uri: string;
}> {
  const containerId = docker(
    'run',
    '--detach',
    '--rm',
    '--name',
    name,
    '--label',
    'ao.session=ap1',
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
      // ignore
    }
    throw new Error('Failed to resolve MongoDB port');
  }

  try {
    await until(async () => {
      try {
        docker(
          'exec',
          containerId,
          'mongosh',
          '--quiet',
          '--eval',
          'db.adminCommand({ ping: 1 }).ok',
        );
        return true;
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
      // ignore
    }
    throw error;
  }

  return {
    containerId,
    uri: `mongodb://127.0.0.1:${port}/ap1_approval_integration?replicaSet=rs0&directConnection=true`,
  };
}

describe('Approval block + @ConsumedAnyEvent() integration (Mongo rs0 + RabbitMQ)', () => {
  const originalServiceName = process.env.SERVICE_NAME;
  let mongoContainer: string | undefined;
  let rabbitContainer: string | undefined;
  let mongoUri: string;
  let rabbitUri: string;
  let amqpConn: amqp.ChannelModel | undefined;
  let amqpChannel: amqp.Channel | undefined;

  beforeAll(async () => {
    const suffix = randomUUID().slice(0, 8);
    const mongo = await startNamedMongoReplicaSet(`ap1-mongo-${suffix}`);
    mongoContainer = mongo.containerId;
    mongoUri = mongo.uri;

    rabbitContainer = docker(
      'run',
      '--detach',
      '--rm',
      '--name',
      `ap1-rmq-${suffix}`,
      '--label',
      'ao.session=ap1',
      '--publish',
      '127.0.0.1::5672',
      'rabbitmq:3.13-management',
    );
    const rabbitPort = docker('port', rabbitContainer, '5672/tcp')
      .split(':')
      .at(-1);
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
    resetDecoratedIntegrationEvents();
    try {
      await Promise.race([
        (async () => {
          await amqpChannel?.close().catch(() => undefined);
          await amqpConn?.close().catch(() => undefined);
        })(),
        delay(2_000),
      ]);
    } finally {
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
    resetDecoratedIntegrationEvents();
  });

  it(
    'publishes approval event via outbox -> @ConsumedAnyEvent receives approval/actor/raw data, dedupes, rolls back on error, propagates correlation/causation/actor, respects exact priority, and passes malformed approval through for handler-level validation',
    async () => {
      const tag = `ap1-${randomUUID().slice(0, 8)}`;
      const exchange = `pm.events.${tag}`;
      const publisherService = `w-timesheet-${tag}`;
      const consumerService = `w-approval-${tag}`;
      const consumerQueue = `${consumerService}.q`;
      const consumerDlx = `${consumerService}.dlx`;
      const consumerDlq = `${consumerService}.dlq`;
      const followUpQueue = `observer.approved.${tag}`;
      const requestsCollection = `approval_requests_${tag}`;

      @IntegrationEvent({
        type: 'timesheet',
        action: 'submitted',
        version: 1,
        data: TimesheetSubmittedData,
        activity: (d): ActivityBlock => ({
          target: { type: 'timesheet', id: d.timesheetId, label: d.label },
          scope: { projectId: d.projectId, label: d.projectName },
        }),
        approval: (d): ApprovalBlock => ({
          intent: 'request',
          subject: { type: 'timesheet', id: d.timesheetId, label: d.label },
          scope: { projectId: d.projectId, label: d.projectName },
          approvers: d.approvers,
        }),
      })
      class TimesheetSubmittedEvent extends BaseEvent<TimesheetSubmittedData> {}

      @IntegrationEvent({
        type: 'task',
        action: 'exact_only',
        version: 1,
        data: ExactTaskData,
      })
      class ExactTaskEvent extends BaseEvent<ExactTaskData> {}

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
            startupTimeoutMs: 5_000,
            timeoutMs: 3_000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
          }),
          EventPublishModule.forFeature([TimesheetSubmittedEvent, ExactTaskEvent]),
        ],
      })
      class PublisherApp {}

      const publisherApp = await NestFactory.create(PublisherApp, {
        logger: false,
        abortOnError: false,
      });
      await publisherApp.init();

      resetDecoratedIntegrationEvents();

      @IntegrationEvent({
        type: 'approval_request',
        action: 'approved',
        version: 1,
        data: ApprovalApprovedData,
      })
      class ApprovalApprovedEvent extends BaseEvent<ApprovalApprovedData> {}

      const anyReceived: ConsumedEnvelope<Record<string, unknown>>[] = [];
      const exactReceived: ConsumedEnvelope<ExactTaskData>[] = [];
      const attemptsByEventId = new Map<string, number>();

      process.env.SERVICE_NAME = consumerService;

      @Controller()
      class ApprovalWorkerController {
        constructor(
          private readonly uow: UnitOfWork,
          private readonly eventBus: EventBus,
        ) {}

        @ConsumedEvent({
          type: 'task',
          action: 'exact_only',
          version: 1,
          data: ExactTaskData,
        })
        async onExact(
          @Payload() event: ConsumedEnvelope<ExactTaskData>,
        ): Promise<void> {
          exactReceived.push(event);
        }

        @ConsumedAnyEvent()
        async onAny(
          @Payload() event: ConsumedEnvelope<Record<string, unknown>>,
        ): Promise<void> {
          const attempt = (attemptsByEventId.get(event.id) ?? 0) + 1;
          attemptsByEventId.set(event.id, attempt);
          anyReceived.push(event);

          if (
            event.approval !== undefined &&
            findApprovalBlockIssues(event.approval).length > 0
          ) {
            throw new NonRetryableError('invalid-approval');
          }

          const conn = consumerApp.get<Connection>(getDatabaseConnectionToken());
          const session = this.uow.currentSession();
          const mode = event.data.mode;
          const subjectId =
            event.approval?.intent === 'request'
              ? event.approval.subject.id
              : String(event.data.timesheetId ?? event.id);

          await conn.db!.collection(requestsCollection).insertOne(
            {
              _id: `${event.id}:${attempt}` as any,
              eventId: event.id,
              subjectId,
              actor: event.actor,
              approval: event.approval,
            },
            { session },
          );

          if (mode === 'non-retryable-rollback') {
            this.eventBus.publish(
              new ApprovalApprovedEvent({
                requestId: randomUUID(),
                subjectId,
              }),
            );
            throw new NonRetryableError('rollback-after-write');
          }

          if (mode === 'fail-once' && attempt === 1) {
            throw new Error('transient-once');
          }

          if (mode === 'publish-followup') {
            this.eventBus.publish(
              new ApprovalApprovedEvent({
                requestId: randomUUID(),
                subjectId,
              }),
            );
          }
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
            retryDelaysMs: [200, 400],
            startupTimeoutMs: 5_000,
            timeoutMs: 3_000,
          }),
          EventPublishModule.forRoot({
            exchange,
            relay: { intervalMs: 40, batchSize: 10, leaseMs: 5_000 },
          }),
          EventPublishModule.forFeature([ApprovalApprovedEvent]),
          EventConsumeModule.forRoot(),
        ],
        controllers: [ApprovalWorkerController],
      })
      class ConsumerApp {}

      const consumerApp = await NestFactory.create(ConsumerApp, {
        logger: false,
        abortOnError: false,
      });
      await consumerApp.init();
      await startRabbitMQ(consumerApp);

      // Observer queue for follow-up events published from @ConsumedAnyEvent()
      await amqpChannel!.assertExchange(exchange, 'topic', { durable: true });
      await amqpChannel!.assertQueue(followUpQueue, { durable: true });
      await amqpChannel!.bindQueue(
        followUpQueue,
        exchange,
        'approval_request.approved',
      );

      try {
        const pubUow = publisherApp.get(UnitOfWork);
        const pubEventBus = publisherApp.get(EventBus);
        const pubRabbit = publisherApp.get(RabbitMQService);
        const conn = consumerApp.get<Connection>(getDatabaseConnectionToken());
        const inbox = conn.db!.collection<InboxRecord>(INBOX_COLLECTION);
        const requests = conn.db!.collection(requestsCollection);
        await conn.db!.createCollection(requestsCollection);

        // 1. No auto-binding for @ConsumedAnyEvent(): unbound key rejects mandatory publish
        const unboundEvent: RmqEvent = {
          id: randomUUID(),
          type: 'timesheet',
          action: 'submitted',
          version: 1,
          source: publisherService,
          occurredAt: new Date().toISOString(),
          correlationId: 'corr-unbound',
          actor: { type: 'user', id: 'u-0' },
          data: { any: true },
        };
        await expect(
          pubRabbit.publishEvent(unboundEvent, { exchange, mandatory: true }),
        ).rejects.toThrow(/matching queue/);

        // Bind timesheet.submitted manually
        await amqpChannel!.bindQueue(consumerQueue, exchange, 'timesheet.submitted');

        // 2. Outbox publish with approval + activity + follow-up -> @ConsumedAnyEvent receives
        //    full approval/actor/raw data AND follow-up preserves correlationId/causationId/actor
        const ts1 = randomUUID();
        const proj1 = randomUUID();
        let ev1!: TimesheetSubmittedEvent;
        process.env.SERVICE_NAME = publisherService;
        await RequestContext.run(
          {
            requestId: 'corr-ap1-main',
            actor: { type: 'user', id: 'user-requester-1' },
          },
          async () => {
            await pubUow.run(async () => {
              ev1 = new TimesheetSubmittedEvent({
                timesheetId: ts1,
                label: 'Timesheet W49',
                projectId: proj1,
                projectName: 'Apollo',
                approvers: ['pm-1', 'pm-2'],
                mode: 'publish-followup',
              });
              pubEventBus.publish(ev1);
            });
          },
        );

        await until(async () =>
          inbox.findOne({ _id: `${consumerService}:${ev1.id}` }),
        );

        const got1 = anyReceived.find((e) => e.id === ev1.id)!;
        expect(got1).toBeDefined();
        expect(got1.actor).toEqual({ type: 'user', id: 'user-requester-1' });
        expect(got1.approval).toEqual({
          intent: 'request',
          subject: { type: 'timesheet', id: ts1, label: 'Timesheet W49' },
          scope: { projectId: proj1, label: 'Apollo' },
          approvers: ['pm-1', 'pm-2'],
        });
        expect(got1.activity).toEqual({
          target: { type: 'timesheet', id: ts1, label: 'Timesheet W49' },
          scope: { projectId: proj1, label: 'Apollo' },
        });
        expect(got1.data).toEqual({
          timesheetId: ts1,
          label: 'Timesheet W49',
          projectId: proj1,
          projectName: 'Apollo',
          approvers: ['pm-1', 'pm-2'],
          mode: 'publish-followup',
        });

        const followUpMsg = await until(
          () => amqpChannel!.get(followUpQueue, { noAck: true }),
          10_000,
        );
        const followUpPacket = JSON.parse(followUpMsg.content.toString());
        expect(followUpPacket.pattern).toBe('approval_request.approved');
        expect(followUpPacket.data.correlationId).toBe('corr-ap1-main');
        expect(followUpPacket.data.causationId).toBe(ev1.id);
        expect(followUpPacket.data.actor).toEqual({
          type: 'user',
          id: 'user-requester-1',
        });
        expect(followUpPacket.data.data.subjectId).toBe(ts1);

        // 3. Duplicate delivery of ev1 -> handler runs once (still 1 business row, 0 DLQ)
        const dupWire: RmqEvent = {
          id: ev1.id,
          type: 'timesheet',
          action: 'submitted',
          version: 1,
          source: publisherService,
          occurredAt: ev1.occurredAt,
          correlationId: 'corr-ap1-main',
          actor: { type: 'user', id: 'user-requester-1' },
          approval: ev1.approval,
          data: ev1.data,
        };
        await pubRabbit.publishEvent(dupWire, { exchange });
        await delay(300);
        expect(attemptsByEventId.get(ev1.id)).toBe(1);
        expect(await requests.countDocuments({ eventId: ev1.id })).toBe(1);
        expect(await amqpChannel!.get(consumerDlq, { noAck: true })).toBe(false);

        // 4a. Handler writes business doc + outbox then throws NonRetryableError ->
        //     rolls back business doc, inbox, AND follow-up outbox; DLQ non-retryable
        const tsRb = randomUUID();
        let evRb!: TimesheetSubmittedEvent;
        await RequestContext.run(
          {
            requestId: 'corr-ap1-rb',
            actor: { type: 'user', id: 'user-rb' },
          },
          async () => {
            await pubUow.run(async () => {
              evRb = new TimesheetSubmittedEvent({
                timesheetId: tsRb,
                label: 'Will Rollback',
                projectId: proj1,
                projectName: 'Apollo',
                approvers: ['pm-1'],
                mode: 'non-retryable-rollback',
              });
              pubEventBus.publish(evRb);
            });
          },
        );

        const rbDead = await until(
          () => amqpChannel!.get(consumerDlq, { noAck: true }),
          10_000,
        );
        expect(rbDead.properties.headers?.['x-failure-reason']).toBe(
          'non-retryable',
        );
        expect(attemptsByEventId.get(evRb.id)).toBe(1);
        expect(await requests.countDocuments({ eventId: evRb.id })).toBe(0);
        expect(
          await inbox.countDocuments({ _id: `${consumerService}:${evRb.id}` }),
        ).toBe(0);
        expect(await amqpChannel!.get(followUpQueue, { noAck: true })).toBe(
          false,
        );

        // 4b. Handler fails once after writing -> rolls back inbox & business doc ->
        //     retry tier (200ms) succeeds on 2nd attempt with exactly 1 business row & 1 inbox row
        const tsRetry = randomUUID();
        let evRetry!: TimesheetSubmittedEvent;
        await pubUow.run(async () => {
          evRetry = new TimesheetSubmittedEvent({
            timesheetId: tsRetry,
            label: 'Retry Once',
            projectId: proj1,
            projectName: 'Apollo',
            approvers: ['pm-1'],
            mode: 'fail-once',
          });
          pubEventBus.publish(evRetry);
        });

        await until(
          async () => inbox.findOne({ _id: `${consumerService}:${evRetry.id}` }),
          10_000,
        );
        expect(attemptsByEventId.get(evRetry.id)).toBe(2);
        expect(await requests.countDocuments({ eventId: evRetry.id })).toBe(1);

        // 5. Exact @ConsumedEvent handler takes priority over @ConsumedAnyEvent()
        const exactTaskId = randomUUID();
        let exactEv!: ExactTaskEvent;
        await pubUow.run(async () => {
          exactEv = new ExactTaskEvent({ taskId: exactTaskId });
          pubEventBus.publish(exactEv);
        });
        await until(() => exactReceived.some((e) => e.id === exactEv.id));
        expect(anyReceived.some((e) => e.id === exactEv.id)).toBe(false);

        // 6. Malformed approval block on RabbitMQ wire:
        // 6a. Exact @ConsumedEvent handler still receives and processes it without DLQ
        const exactBadApprovalId = randomUUID();
        const exactBadTaskId = randomUUID();
        amqpChannel!.publish(
          exchange,
          'task.exact_only',
          Buffer.from(
            JSON.stringify({
              pattern: 'task.exact_only',
              data: {
                id: exactBadApprovalId,
                type: 'task',
                action: 'exact_only',
                version: 1,
                source: publisherService,
                occurredAt: new Date().toISOString(),
                correlationId: 'corr-exact-bad-approval',
                actor: { type: 'user', id: 'u-exact' },
                approval: { intent: 'reassign', approvers: ['pm-1'] },
                data: { taskId: exactBadTaskId },
              },
            }),
          ),
          {
            contentType: 'application/json',
            messageId: exactBadApprovalId,
            headers: { 'x-rmq-event': 1, 'x-event-version': 1 },
          },
        );
        await until(() =>
          exactReceived.some((e) => e.id === exactBadApprovalId),
        );
        expect(
          await inbox.countDocuments({
            _id: `${consumerService}:${exactBadApprovalId}`,
          }),
        ).toBe(1);
        expect(await amqpChannel!.get(consumerDlq, { noAck: true })).toBe(
          false,
        );

        // 6b. Catch-all @ConsumedAnyEvent receives malformed approval block, validates
        //     with findApprovalBlockIssues(), throws NonRetryableError -> rolls back
        //     inbox and lands in DLQ with x-failure-reason: non-retryable.
        const badEventId = randomUUID();
        amqpChannel!.publish(
          exchange,
          'timesheet.submitted',
          Buffer.from(
            JSON.stringify({
              pattern: 'timesheet.submitted',
              data: {
                id: badEventId,
                type: 'timesheet',
                action: 'submitted',
                version: 1,
                source: publisherService,
                occurredAt: new Date().toISOString(),
                correlationId: 'corr-bad-approval',
                actor: { type: 'user', id: 'u-bad' },
                approval: { intent: 'reassign', approvers: ['pm-1'] },
                data: { timesheetId: randomUUID() },
              },
            }),
          ),
          {
            contentType: 'application/json',
            messageId: badEventId,
            headers: { 'x-rmq-event': 1, 'x-event-version': 1 },
          },
        );
        const badDead = await until(
          () => amqpChannel!.get(consumerDlq, { noAck: true }),
          10_000,
        );
        expect(badDead.properties.headers?.['x-failure-reason']).toBe(
          'non-retryable',
        );
        expect(anyReceived.some((e) => e.id === badEventId)).toBe(true);
        expect(attemptsByEventId.get(badEventId)).toBe(1);
        expect(
          await inbox.countDocuments({
            _id: `${consumerService}:${badEventId}`,
          }),
        ).toBe(0);
      } finally {
        await consumerApp.close();
        await publisherApp.close();
      }
    },
    60_000,
  );
});

import { metrics } from '@opentelemetry/api';
import 'reflect-metadata';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { CqrsModule } from '@nestjs/cqrs';
import { IsString } from 'class-validator';
import { Types } from 'mongoose';
import { getDatabaseConnectionToken, UnitOfWork } from '@lib-infrastructure/database';
import { RabbitMQService } from '@lib-infrastructure/rabbitmq';
import {
  BaseEvent,
  EventPublishModule,
  IntegrationEvent,
  OutboxRelayService,
  resetDecoratedIntegrationEvents,
} from '../src';
import {
  createFakeConnection,
  type FakeOutboxDoc,
  FakeUnitOfWork,
  InMemoryOutboxCollection,
} from './test-doubles';

class RelayData {
  @IsString()
  seq!: string;
}

function makeDoc(overrides: Partial<FakeOutboxDoc> & { _id: string }): FakeOutboxDoc {
  const now = new Date('2026-12-05T10:00:00.000Z');
  return {
    seq: new Types.ObjectId(),
    source: 'w-relay-test',
    routingKey: 'task.completed',
    envelope: {
      id: overrides._id,
      type: 'task',
      action: 'completed',
      version: 1,
      source: overrides.source ?? 'w-relay-test',
      occurredAt: now.toISOString(),
      correlationId: overrides._id,
      actor: { type: 'system', id: overrides.source ?? 'w-relay-test' },
      data: { seq: overrides._id },
    },
    status: 'pending',
    attempts: 0,
    nextAttemptAt: now,
    lastError: null,
    lockedBy: null,
    lockedUntil: null,
    createdAt: now,
    publishedAt: null,
    ...overrides,
  };
}

describe('OutboxRelayService', () => {
  const originalServiceName = process.env.SERVICE_NAME;

  beforeEach(() => {
    process.env.SERVICE_NAME = 'w-relay-test';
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

  async function bootRelay(options: {
    collection: InMemoryOutboxCollection;
    publishEvent: jest.Mock;
    publishCommand?: jest.Mock;
    exchange?: string;
    relay?: {
      intervalMs?: number;
      backlogIntervalMs?: number;
      batchSize?: number;
      leaseMs?: number;
      maxBackoffMs?: number;
    };
  }) {
    resetDecoratedIntegrationEvents();

    @IntegrationEvent({ type: 'task', action: 'completed', version: 1, data: RelayData })
    class RelayEvent extends BaseEvent<RelayData> {}

    @Module({
      imports: [
        CqrsModule.forRoot(),
        EventPublishModule.forRoot({
          exchange: options.exchange ?? 'pm.events',
          relay: {
            intervalMs: 60_000, // large so we control processBatch deterministically
            ...options.relay,
          },
        }),
        EventPublishModule.forFeature([RelayEvent]),
      ],
      providers: [
        {
          provide: getDatabaseConnectionToken(),
          useValue: createFakeConnection(options.collection),
        },
        { provide: UnitOfWork, useValue: new FakeUnitOfWork() },
        {
          provide: RabbitMQService,
          useValue: { publishEvent: options.publishEvent, publishCommand: options.publishCommand },
        },
      ],
    })
    class RelayApp {}

    const app = await NestFactory.create(RelayApp, {
      logger: false,
      abortOnError: false,
    });
    await app.init();
    return { app, relay: app.get(OutboxRelayService) };
  }

  it('forwards persisted context, records confirm lag, and throttles the pending count to 15 seconds', async () => {
    const carrier = { traceparent: '00-12345678901234567890123456789012-1234567890123456-01', tracestate: 'vendor=value' };
    const collection = new InMemoryOutboxCollection();
    collection.docs.push(Object.assign(makeDoc({ _id: 'traced' }), { traceContext: carrier }));
    const count = jest.fn(async () => 7);
    (collection as any).countDocuments = count;
    const record = jest.fn();
    const m = metrics.getMeter('test');
    jest.spyOn(m, 'createHistogram').mockReturnValue({ record } as never);
    jest.spyOn(metrics, 'getMeter').mockReturnValue(m);
    const publishEvent = jest.fn(async () => undefined);
    const { app, relay } = await bootRelay({ collection, publishEvent });
    try {
      await relay.processBatch();
      expect(publishEvent.mock.calls[0][1]).toMatchObject({ traceContext: carrier });
      expect(record).toHaveBeenCalledWith(expect.any(Number), { service: 'w-relay-test' });
      const now = Date.now();
      const clock = jest.spyOn(Date, 'now').mockReturnValue(now);
      const observe = jest.fn();
      await (relay as any).observePending({ observe });
      await (relay as any).observePending({ observe });
      expect(count).toHaveBeenCalledTimes(1);
      expect(count).toHaveBeenCalledWith({ source: 'w-relay-test', status: 'pending' }, { hint: 'event_outbox_source_status_fifo', maxTimeMS: 2000 });
      expect(observe).toHaveBeenCalledWith(7, { service: 'w-relay-test' });
      clock.mockReturnValue(now + 15000);
      await (relay as any).observePending({ observe });
      expect(count).toHaveBeenCalledTimes(2);
    } finally { jest.restoreAllMocks(); await app.close(); }
  });

  it('relays a legacy outbox envelope with an ignored approval field', async () => {
    const collection = new InMemoryOutboxCollection();
    const row = makeDoc({ _id: 'legacy-approval' });
    Object.assign(row.envelope, { approval: { intent: 'reassign', approvers: null } });
    collection.docs.push(row);
    const publishEvent = jest.fn(async () => undefined);
    const { app, relay } = await bootRelay({ collection, publishEvent });
    try {
      await relay.processBatch();
      expect(publishEvent).toHaveBeenCalledTimes(1);
      expect(publishEvent.mock.calls[0][0]).toMatchObject({ id: row._id });
      expect(collection.docs[0].status).toBe('published');
    } finally {
      await app.close();
    }
  });

  it('isolates command/event namespaces with the same destination and preserves legacy/new event FIFO', async () => {
    const collection = new InMemoryOutboxCollection();
    const time = Date.now() - 1000;
    collection.docs.push(
      makeDoc({ _id: 'command-first', kind: 'command', destination: 'pm.events', createdAt: new Date(time) }),
      makeDoc({ _id: 'legacy-first', createdAt: new Date(time + 1) }),
      makeDoc({ _id: 'new-middle', kind: 'event', destination: 'pm.events', createdAt: new Date(time + 2) }),
      makeDoc({ _id: 'legacy-last', createdAt: new Date(time + 3) }),
    );
    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const publishCommand = jest.fn().mockRejectedValue(Object.assign(new Error('unroutable'), { code: 'UNROUTABLE' }));
    const { app, relay } = await bootRelay({ collection, publishEvent, publishCommand });
    try {
      expect(await relay.processBatch()).toBe(3);
      expect(publishEvent.mock.calls.map(([event]) => event.id)).toEqual(['legacy-first', 'new-middle', 'legacy-last']);
      expect(publishCommand).toHaveBeenCalledTimes(1);
      expect(collection.docs[0]).toMatchObject({ status: 'pending', attempts: 1 });
      expect(await relay.processBatch()).toBe(0);
      expect(publishCommand).toHaveBeenCalledTimes(1);
    } finally { await app.close(); }
  });

  it('creates no indexes on init (w-index-generator owns them)', async () => {
    const collection = new InMemoryOutboxCollection();
    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const { app } = await bootRelay({ collection, publishEvent });
    try {
      expect(collection.createdIndexes).toEqual([]);
    } finally {
      await app.close();
    }
  });

  it('publishes own-source pending rows FIFO by monotonic seq even on equal createdAt and reversed UUIDs', async () => {
    const collection = new InMemoryOutboxCollection();
    const sameTs = new Date('2026-12-05T10:00:00.000Z');
    // Reversed lexical UUIDs so UUID tie-breaking would invert order!
    const idFirst = 'ffffffff-ffff-4fff-8fff-ffffffffffff';
    const idSecond = '11111111-1111-4111-8111-111111111111';
    const idThird = '55555555-5555-4555-8555-555555555555';
    const idOther = '00000000-0000-4000-8000-000000000099';

    const seq1 = new Types.ObjectId();
    const seq2 = new Types.ObjectId();
    const seq3 = new Types.ObjectId();

    collection.docs.push(
      makeDoc({ _id: idThird, seq: seq3, createdAt: sameTs }),
      makeDoc({ _id: idSecond, seq: seq2, createdAt: sameTs }),
      makeDoc({ _id: idFirst, seq: seq1, createdAt: sameTs }),
      makeDoc({ _id: idOther, seq: new Types.ObjectId(), source: 'w-other-service', createdAt: sameTs }),
    );

    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const { app, relay } = await bootRelay({
      collection,
      publishEvent,
      exchange: 'pm.events',
    });
    try {
      await relay.processBatch();

      expect(publishEvent).toHaveBeenCalledTimes(3);
      expect(publishEvent.mock.calls.map((c) => c[0].id)).toEqual([
        idFirst,
        idSecond,
        idThird,
      ]);
      for (const call of publishEvent.mock.calls) {
        expect(call[1]).toEqual({ exchange: 'pm.events', mandatory: false, traceContext: {} });
      }

      for (const id of [idFirst, idSecond, idThird]) {
        const doc = collection.docs.find((d) => d._id === id)!;
        expect(doc.status).toBe('published');
        expect(doc.publishedAt).toBeInstanceOf(Date);
        expect(doc.lockedBy).toBeNull();
        expect(doc.lockedUntil).toBeNull();
        expect(doc.lastError).toBeNull();
      }
      // Other service row untouched
      expect(collection.docs.find((d) => d._id === idOther)!.status).toBe(
        'pending',
      );
    } finally {
      await app.close();
    }
  });

  it('orders cross-process events milliseconds apart by createdAt even when ObjectId random bytes invert seq', async () => {
    const collection = new InMemoryOutboxCollection();
    const idProcA = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa';
    const idProcB = 'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb';
    // Same second (0x6931abcd), Process A has higher random bytes (ffff...) than Process B (0000...)
    // yet Process A happened 40ms BEFORE Process B!
    const seqProcA = new Types.ObjectId('6931abcdffffffffff000001');
    const seqProcB = new Types.ObjectId('6931abcd0000000000000001');
    const tA = new Date('2026-12-05T10:00:00.100Z');
    const tB = new Date('2026-12-05T10:00:00.140Z');

    collection.docs.push(
      makeDoc({ _id: idProcB, seq: seqProcB, createdAt: tB, nextAttemptAt: tB }),
      makeDoc({ _id: idProcA, seq: seqProcA, createdAt: tA, nextAttemptAt: tA }),
    );

    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const { app, relay } = await bootRelay({ collection, publishEvent });
    try {
      await relay.processBatch();
      expect(publishEvent.mock.calls.map((c) => c[0].id)).toEqual([
        idProcA,
        idProcB,
      ]);
    } finally {
      await app.close();
    }
  });

  it('stops batch on failure, applies exponential backoff capped at maxBackoffMs, and preserves FIFO order', async () => {
    const collection = new InMemoryOutboxCollection();
    const t1 = new Date('2026-12-05T10:00:00.000Z');
    const t2 = new Date('2026-12-05T10:00:01.000Z');
    const id1 = '00000000-0000-4000-8000-000000000011';
    const id2 = '00000000-0000-4000-8000-000000000012';
    const id3 = '00000000-0000-4000-8000-000000000013';

    collection.docs.push(
      makeDoc({ _id: id1, createdAt: t1 }),
      makeDoc({ _id: id2, createdAt: t2 }),
      makeDoc({ _id: id3, createdAt: new Date(t2.getTime() + 1000) }),
    );

    let failSecond = true;
    const publishEvent = jest.fn(async (env) => {
      if (env.id === id2 && failSecond) {
        throw new Error('broker unavailable');
      }
    });

    const { app, relay } = await bootRelay({
      collection,
      publishEvent,
      relay: { maxBackoffMs: 5000 },
    });
    try {
      const beforeFail = Date.now();
      await relay.processBatch();

      // id1 published, id2 failed, id3 MUST NOT be attempted
      expect(publishEvent.mock.calls.map((c) => c[0].id)).toEqual([id1, id2]);
      expect(collection.docs.find((d) => d._id === id1)!.status).toBe('published');

      const doc2 = collection.docs.find((d) => d._id === id2)!;
      expect(doc2.status).toBe('pending');
      expect(doc2.attempts).toBe(1);
      expect(doc2.lastError).toEqual({
        name: 'Error',
        code: 'UNKNOWN',
        category: 'broker_unavailable',
        attempt: 1,
        at: expect.any(String),
        fingerprint: expect.stringMatching(/^[0-9a-f]{16}$/),
      });
      expect(Object.hasOwn(doc2.lastError as object, 'message')).toBe(false);
      expect(doc2.lockedBy).toBeNull();
      expect(doc2.lockedUntil).toBeNull();
      const delay1 = doc2.nextAttemptAt.getTime() - beforeFail;
      expect(delay1).toBeGreaterThanOrEqual(900);
      expect(delay1).toBeLessThanOrEqual(2000);

      // id3 lease must be released and still pending
      const doc3 = collection.docs.find((d) => d._id === id3)!;
      expect(doc3.status).toBe('pending');
      expect(doc3.lockedBy).toBeNull();
      expect(doc3.lockedUntil).toBeNull();

      // Immediate second tick while id2 is in backoff MUST NOT overtake with id3
      await relay.processBatch();
      expect(publishEvent).toHaveBeenCalledTimes(2);

      // Simulate high attempts to verify maxBackoffMs cap (5000ms)
      const doc2Current = collection.docs.find((d) => d._id === id2)!;
      doc2Current.attempts = 10;
      doc2Current.nextAttemptAt = new Date(Date.now() - 1000);
      const beforeCappedFail = Date.now();
      await relay.processBatch();
      const doc2AfterCap = collection.docs.find((d) => d._id === id2)!;
      const cappedDelay = doc2AfterCap.nextAttemptAt.getTime() - beforeCappedFail;
      expect(doc2AfterCap.attempts).toBe(11);
      expect(cappedDelay).toBeGreaterThanOrEqual(4800);
      expect(cappedDelay).toBeLessThanOrEqual(6000);

      // Once broker recovers and backoff expires, id2 then id3 publish in order
      failSecond = false;
      doc2AfterCap.nextAttemptAt = new Date(Date.now() - 1000);
      await relay.processBatch();
      expect(publishEvent.mock.calls.slice(3).map((c) => c[0].id)).toEqual([
        id2,
        id3,
      ]);
      expect(collection.docs.every((d) => d.status === 'published')).toBe(true);
    } finally {
      await app.close();
    }
  });

  it('respects active foreign lease and steals expired lease after crash', async () => {
    const collection = new InMemoryOutboxCollection();
    const id1 = '00000000-0000-4000-8000-000000000021';
    const id2 = '00000000-0000-4000-8000-000000000022';

    collection.docs.push(
      makeDoc({
        _id: id1,
        lockedBy: 'other-relay-instance',
        lockedUntil: new Date(Date.now() + 30_000),
      }),
      makeDoc({
        _id: id2,
        createdAt: new Date('2026-12-05T10:00:05.000Z'),
      }),
    );

    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const { app, relay } = await bootRelay({ collection, publishEvent });
    try {
      // While head is leased by another relay, neither id1 nor id2 is published
      await relay.processBatch();
      expect(publishEvent).not.toHaveBeenCalled();

      // Simulate lease expiry (crashed relay)
      collection.docs[0].lockedUntil = new Date(Date.now() - 1000);
      await relay.processBatch();
      expect(publishEvent.mock.calls.map((c) => c[0].id)).toEqual([id1, id2]);
    } finally {
      await app.close();
    }
  });

  it('drains in-flight publish on graceful shutdown and releases unattempted batch leases', async () => {
    const collection = new InMemoryOutboxCollection();
    const id1 = '00000000-0000-4000-8000-000000000031';
    const id2 = '00000000-0000-4000-8000-000000000032';

    collection.docs.push(
      makeDoc({ _id: id1, createdAt: new Date('2026-12-05T10:00:00.000Z') }),
      makeDoc({ _id: id2, createdAt: new Date('2026-12-05T10:00:01.000Z') }),
    );

    let releaseFirst!: () => void;
    let firstStarted!: () => void;
    const firstStartedPromise = new Promise<void>((r) => {
      firstStarted = r;
    });
    const publishEvent = jest.fn(async () => {
      firstStarted();
      await new Promise<void>((r) => {
        releaseFirst = r;
      });
    });

    const { app, relay } = await bootRelay({ collection, publishEvent });
    const batchPromise = relay.processBatch();
    await firstStartedPromise;

    let closed = false;
    const closePromise = app.close().then(() => {
      closed = true;
    });
    await new Promise((r) => setTimeout(r, 20));
    expect(closed).toBe(false);

    releaseFirst();
    await Promise.all([batchPromise, closePromise]);
    expect(closed).toBe(true);

    // First finished publishing; second was NOT attempted and its lease was released
    expect(publishEvent).toHaveBeenCalledTimes(1);
    expect(collection.docs.find((d) => d._id === id1)!.status).toBe('published');
    const doc2 = collection.docs.find((d) => d._id === id2)!;
    expect(doc2.status).toBe('pending');
    expect(doc2.lockedBy).toBeNull();
    expect(doc2.lockedUntil).toBeNull();
  });

  it('aborts stale batch immediately when lease is lost before or during publish and never clobbers new owner', async () => {
    const collection = new InMemoryOutboxCollection();
    const id1 = '00000000-0000-4000-8000-000000000041';
    const id2 = '00000000-0000-4000-8000-000000000042';
    const id3 = '00000000-0000-4000-8000-000000000043';

    collection.docs.push(
      makeDoc({ _id: id1, seq: new Types.ObjectId() }),
      makeDoc({ _id: id2, seq: new Types.ObjectId() }),
      makeDoc({ _id: id3, seq: new Types.ObjectId() }),
    );

    const publishEvent = jest.fn(async (env) => {
      if (env.id === id1) {
        // Simulate lease expiring during id1 publish and Relay B taking over id1, id2, id3
        const newOwnerExpiry = new Date(Date.now() + 30_000);
        for (const doc of collection.docs) {
          doc.lockedBy = 'relay-b-owner';
          doc.lockedUntil = newOwnerExpiry;
        }
      }
    });

    const { app, relay } = await bootRelay({
      collection,
      publishEvent,
      relay: { leaseMs: 120 },
    });
    try {
      await relay.processBatch();

      // Relay A must NOT publish id2 or id3 after losing ownership on id1
      expect(publishEvent.mock.calls.map((c) => c[0].id)).toEqual([id1]);
      // Relay A must NOT have marked id1 published or cleared Relay B's lease!
      for (const doc of collection.docs) {
        expect(doc.status).toBe('pending');
        expect(doc.lockedBy).toBe('relay-b-owner');
      }
    } finally {
      await app.close();
    }
  });

  it('renews lease in flight during a slow batch that exceeds initial leaseMs', async () => {
    const collection = new InMemoryOutboxCollection();
    const ids = [
      '00000000-0000-4000-8000-000000000051',
      '00000000-0000-4000-8000-000000000052',
      '00000000-0000-4000-8000-000000000053',
      '00000000-0000-4000-8000-000000000054',
    ];
    for (const id of ids) {
      collection.docs.push(makeDoc({ _id: id, seq: new Types.ObjectId() }));
    }

    const observedExpiries: number[] = [];
    const publishEvent = jest.fn(async () => {
      const remaining = collection.docs.find((d) => d._id === ids[3])!;
      if (remaining.lockedUntil) {
        observedExpiries.push(remaining.lockedUntil.getTime());
      }
      await new Promise((r) => setTimeout(r, 45));
    });

    const { app, relay } = await bootRelay({
      collection,
      publishEvent,
      relay: { leaseMs: 120 },
    });
    try {
      // Total batch time ~180ms > 120ms lease, but each publish is 45ms < 120ms
      await relay.processBatch();
      expect(publishEvent.mock.calls.map((c) => c[0].id)).toEqual(ids);
      expect(collection.docs.every((d) => d.status === 'published')).toBe(true);
      // Lease on later item was extended beyond its initial expiry
      expect(observedExpiries[observedExpiries.length - 1]).toBeGreaterThan(
        observedExpiries[0],
      );
    } finally {
      await app.close();
    }
  });

  it('persists only allowlisted structured lastError (omitting foreign error messages) and logs eventId/source/routingKey unmasked', async () => {
    const collection = new InMemoryOutboxCollection();
    const id1 = '550e8400-e29b-41d4-a716-446655440061';
    collection.docs.push(makeDoc({ _id: id1, seq: new Types.ObjectId() }));

    const syntheticError = Object.assign(
      new Error(
        '{"password":\n"ev4-nl-secret"}; Cookie: sid=ev4-c1; rm=ev4-c2; ' +
          'Authorization: Basic\r\n ZXZ0ZXN0OmZha2U=; %70assword=ev4-urlenc',
      ),
      { name: 'ev4_private_note', code: 's7pass' },
    );

    const capturedLogs: string[] = [];
    const publishEvent = jest.fn().mockRejectedValue(syntheticError);
    const { app, relay } = await bootRelay({ collection, publishEvent });
    const loggerRef = (relay as unknown as { logger: object }).logger;
    const warnSpy = jest
      .spyOn(Object.getPrototypeOf(Object.getPrototypeOf(loggerRef)), 'warn')
      .mockImplementation((msg: unknown) => {
        capturedLogs.push(String(msg));
      });
    try {
      await relay.processBatch();
      const doc = collection.docs[0];
      expect(doc.lastError).toEqual({
        name: 'Error',
        code: 'UNKNOWN',
        category: 'unknown',
        attempt: 1,
        at: expect.any(String),
        fingerprint: expect.stringMatching(/^[0-9a-f]{16}$/),
      });
      expect(Object.hasOwn(doc.lastError as object, 'message')).toBe(false);

      const serialized = JSON.stringify(doc.lastError);
      const logLine = capturedLogs.join('\n');
      expect(capturedLogs.length).toBeGreaterThanOrEqual(1);
      // Explicit eventId, source, routingKey are preserved unmasked
      expect(logLine).toContain(id1);
      expect(logLine).toContain('w-relay-test');
      expect(logLine).toContain('task.completed');
      for (const secret of [
        'ev4-nl-secret',
        'ev4-c1',
        'ev4-c2',
        'ZXZ0ZXN0OmZha2U=',
        'ev4-urlenc',
        'ev4_private_note',
        's7pass',
      ]) {
        expect(serialized).not.toContain(secret);
        expect(logLine).not.toContain(secret);
      }
    } finally {
      warnSpy.mockRestore();
      await app.close();
    }
  });

  it.each([
    ['drains a backlog without waiting intervalMs', undefined, 5],
    ['can disable draining with backlogIntervalMs', 60_000, 2],
  ])('%s', async (_name, backlogIntervalMs, expected) => {
    const collection = new InMemoryOutboxCollection();
    for (let i = 0; i < 5; i++) collection.docs.push(makeDoc({ _id: `row-${i}` }));
    const publishEvent = jest.fn().mockResolvedValue(undefined);
    const { app } = await bootRelay({
      collection,
      publishEvent,
      relay: {
        intervalMs: 100,
        batchSize: 2,
        ...(backlogIntervalMs === undefined ? {} : { backlogIntervalMs }),
      },
    });
    try {
      // Without draining the second batch would need a second 100ms tick, then 60s.
      await new Promise((r) => setTimeout(r, 150));
      expect(publishEvent).toHaveBeenCalledTimes(expected);
    } finally {
      await app.close();
    }
  });
});

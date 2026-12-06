import {
  describe,
  test,
  beforeAll,
  afterAll,
  afterEach,
  jest,
} from '@jest/globals';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import type { EventPublishAdapter, RunningInstance } from './contract';
import {
  DEFAULT_EXCHANGE,
  DEFAULT_SERVICE_NAME,
  ISO_UTC_MS_RE,
  SEVEN_DAYS_SECONDS,
  UUID_V4_RE,
  delay,
  makeTaskCompletedData,
  makeTaskCompletedV2Data,
  until,
} from './fixtures';

jest.setTimeout(60_000);

export function registerEventPublishConformance(
  name: string,
  createAdapter: () => Promise<EventPublishAdapter>,
): void {
  describe(name, () => {
    let adapter: EventPublishAdapter;
    const activeInstances: RunningInstance[] = [];

    beforeAll(async () => {
      adapter = await createAdapter();
    });

    afterEach(async () => {
      while (activeInstances.length > 0) {
        const instance = activeInstances.pop()!;
        await instance.close();
      }
      if (adapter) {
        await adapter.reset();
      }
    });

    afterAll(async () => {
      await adapter?.close();
    });

    async function bootTracked(
      options?: Parameters<EventPublishAdapter['boot']>[0],
    ): Promise<RunningInstance> {
      const instance = await adapter.boot(options);
      activeInstances.push(instance);
      return instance;
    }

    async function closeTracked(instance: RunningInstance): Promise<void> {
      const idx = activeInstances.indexOf(instance);
      if (idx >= 0) activeInstances.splice(idx, 1);
      await instance.close();
    }

    // =========================================================================
    // Group A: routingKeyOf rules (E13 & Section 3)
    // =========================================================================

    test('routingKeyOf returns <type>.<action> without version for valid events', () => {
      const {
        TaskCompletedEvent,
        TaskCompletedV2Event,
        TimeEntrySubmittedForReviewEvent,
      } = adapter.knownEvents;

      assert.equal(adapter.routingKeyOf(TaskCompletedEvent), 'task.completed');
      // Version lives in envelope and x-event-version header, never in routing key (E13).
      assert.equal(
        adapter.routingKeyOf(TaskCompletedV2Event),
        'task.completed',
      );
      assert.equal(
        adapter.routingKeyOf(TimeEntrySubmittedForReviewEvent),
        'time_entry.submitted_for_review',
      );
    });

    test('routingKeyOf throws for a class without @IntegrationEvent', () => {
      assert.throws(() =>
        adapter.routingKeyOf(adapter.knownEvents.PlainUnregisteredEvent),
      );
      assert.throws(() => adapter.routingKeyOf(class Undecorated {}));
    });

    // =========================================================================
    // Group B: Transactional Outbox & UnitOfWork semantics (E1-E2, E5-E9, E12)
    // =========================================================================

    test('commit persists domain write and exactly one outbox row with exact envelope and RequestContext', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });
      const payload = makeTaskCompletedData();
      const requestId = randomUUID();
      const causationId = randomUUID();
      let handledDuringTx = false;
      let afterCommitRan = false;
      let eventId = '';

      await app.runInTx(
        async () => {
          assert.equal(app.inTransaction(), true);
          await app.saveDomainItem('task-1', 'done');
          app.afterCommit(() => {
            afterCommitRan = true;
          });
          eventId = await app.publishTaskCompleted(payload);
          handledDuringTx = app.localIntegrationHandled().length > 0;
          assert.equal(afterCommitRan, false);
        },
        { requestId, causationId },
      );

      assert.equal(app.inTransaction(), false);
      assert.equal(handledDuringTx, false, 'local handler must wait for commit');
      assert.equal(afterCommitRan, true, 'afterCommit callback must run on commit');

      const items = await app.listDomainItems();
      assert.deepEqual(items, [{ key: 'task-1', value: 'done' }]);

      const outbox = await adapter.listOutbox();
      assert.equal(outbox.length, 1, 'commit must write exactly one outbox row');

      const row = outbox[0];
      assert.match(eventId, UUID_V4_RE);
      assert.equal(row._id, eventId);
      assert.equal(row.source, DEFAULT_SERVICE_NAME);
      assert.equal(row.routingKey, 'task.completed');
      assert.equal(row.status, 'pending');
      assert.equal(row.attempts, 0);
      assert.ok(row.createdAt instanceof Date, 'createdAt must be a Date');
      assert.equal(row.publishedAt ?? null, null);

      const env = row.envelope;
      assert.equal(env.id, eventId);
      assert.equal(env.type, 'task');
      assert.equal(env.action, 'completed');
      assert.equal(env.version, 1);
      assert.equal(env.source, DEFAULT_SERVICE_NAME);
      assert.match(env.occurredAt, ISO_UTC_MS_RE);
      assert.ok(Number.isFinite(Date.parse(env.occurredAt)));
      assert.equal(env.correlationId, requestId);
      assert.equal(env.causationId, causationId);
      assert.deepEqual(env.data, payload);

      await until(
        () => app.localIntegrationHandled().length === 1,
        2_000,
        10,
        'local @EventsHandler should run after commit',
      );
      assert.equal(app.localIntegrationHandled()[0].id, eventId);
    });

    test('background publish without RequestContext uses event.id as correlationId and omits causationId', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });
      const payload = makeTaskCompletedData();
      let eventId = '';

      await app.runInTx(async () => {
        eventId = await app.publishTaskCompleted(payload);
      });

      const outbox = await adapter.listOutbox();
      assert.equal(outbox.length, 1);
      assert.equal(outbox[0].envelope.id, eventId);
      assert.equal(outbox[0].envelope.correlationId, eventId);
      assert.equal(outbox[0].envelope.causationId, undefined);
    });

    test('rollback leaves neither domain write nor outbox row and skips local integration handlers', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });
      const payload = makeTaskCompletedData();
      let afterCommitRan = false;

      await assert.rejects(
        app.runInTx(async () => {
          await app.saveDomainItem('task-rollback', 'done');
          app.afterCommit(() => {
            afterCommitRan = true;
          });
          await app.publishTaskCompleted(payload);
          throw new Error('simulated-tx-failure');
        }),
        /simulated-tx-failure/,
      );

      assert.equal(afterCommitRan, false, 'afterCommit must not run on rollback');
      assert.deepEqual(await app.listDomainItems(), []);
      assert.deepEqual(await adapter.listOutbox(), []);
      assert.deepEqual(app.localIntegrationHandled(), []);
      assert.deepEqual(await adapter.listDelivered(), []);
    });

    test('nested uow.run joins outer transaction and rolls back outbox if outer fails', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      await assert.rejects(
        app.runInTx(async () => {
          await app.saveDomainItem('outer', '1');
          await app.runNestedTx(async () => {
            assert.equal(app.inTransaction(), true);
            await app.saveDomainItem('inner', '2');
            await app.publishTaskCompleted(makeTaskCompletedData());
          });
          throw new Error('outer-abort');
        }),
        /outer-abort/,
      );

      assert.deepEqual(await app.listDomainItems(), []);
      assert.deepEqual(await adapter.listOutbox(), []);
      assert.deepEqual(app.localIntegrationHandled(), []);

      // Nested commit succeeds atomically once outer commits.
      await app.runInTx(async () => {
        await app.saveDomainItem('outer-ok', '1');
        await app.runNestedTx(async () => {
          await app.saveDomainItem('inner-ok', '2');
          await app.publishTaskCompleted(makeTaskCompletedData());
        });
      });

      assert.equal((await app.listDomainItems()).length, 2);
      assert.equal((await adapter.listOutbox()).length, 1);
    });

    test('publish registered event outside uow.run throws EventOutsideTransactionError and writes no outbox', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      await assert.rejects(
        () => app.publishTaskCompleted(makeTaskCompletedData()),
        (error: unknown) => {
          assert.ok(
            error instanceof adapter.EventOutsideTransactionError,
            `Expected EventOutsideTransactionError, got ${String(error)}`,
          );
          return true;
        },
      );

      assert.deepEqual(await adapter.listOutbox(), []);
      assert.deepEqual(app.localIntegrationHandled(), []);
    });

    test('invalid event data fails class-validator check inside uow.run and rolls back transaction', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      await assert.rejects(
        app.runInTx(async () => {
          await app.saveDomainItem('invalid-payload', 'should-rollback');
          await app.publishTaskCompleted({
            taskId: 'not-a-uuid',
            projectId: 'also-bad',
            completedBy: '',
            completedAt: 'not-iso',
          });
        }),
      );

      assert.deepEqual(await app.listDomainItems(), []);
      assert.deepEqual(await adapter.listOutbox(), []);
    });

    test('unregistered event runs local handlers only and writes nothing to outbox', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 30 },
      });

      // Must work outside uow.run without throwing EventOutsideTransactionError (E6 + E12).
      await app.publishLocalEvent({ note: 'outside-tx' });
      await app.runInTx(async () => {
        await app.publishLocalEvent({ note: 'inside-tx' });
      });

      await until(
        () => app.localUnregisteredHandled().length === 2,
        2_000,
        10,
        'local handlers should receive unregistered events',
      );
      await delay(80);

      assert.deepEqual(
        app.localUnregisteredHandled().map((e) => e.note),
        ['outside-tx', 'inside-tx'],
      );
      assert.deepEqual(await adapter.listOutbox(), []);
      assert.deepEqual(await adapter.listDelivered(), []);
    });

    test('parallel event versions share routing key and distinguish version in envelope and header', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 25, batchSize: 10 },
      });

      let idV1 = '';
      let idV2 = '';
      await app.runInTx(async () => {
        idV1 = await app.publishTaskCompleted(makeTaskCompletedData());
        idV2 = await app.publishTaskCompletedV2(makeTaskCompletedV2Data());
      });

      const delivered = await until(
        async () => {
          const msgs = await adapter.listDelivered();
          return msgs.length >= 2 ? msgs : false;
        },
        5_000,
        20,
        'both v1 and v2 events should be delivered',
      );

      const m1 = delivered.find((m) => m.envelope.id === idV1);
      const m2 = delivered.find((m) => m.envelope.id === idV2);
      assert.ok(m1, 'v1 message delivered');
      assert.ok(m2, 'v2 message delivered');
      assert.equal(m1.routingKey, 'task.completed');
      assert.equal(m2.routingKey, 'task.completed');
      assert.equal(m1.envelope.version, 1);
      assert.equal(m2.envelope.version, 2);
      assert.equal(m1.headers['x-event-version'], 1);
      assert.equal(m2.headers['x-event-version'], 2);
    });

    // =========================================================================
    // Group C: Relay Delivery, Concurrency, Crash Recovery, Ordering & TTL (E4, Sec 4)
    // =========================================================================

    test('relay publishes non-mandatory when no queue is bound to exchange', async () => {
      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        bindCatchAllQueue: false,
        relay: { intervalMs: 25 },
      });

      let eventId = '';
      await app.runInTx(async () => {
        eventId = await app.publishTaskCompleted(makeTaskCompletedData());
      });

      const published = await until(
        async () => {
          const rows = await adapter.listOutbox();
          const row = rows.find((r) => r._id === eventId);
          return row?.status === 'published' ? row : false;
        },
        5_000,
        20,
        'non-mandatory publish must succeed even with zero bound queues',
      );

      assert.equal(published.status, 'published');
      assert.ok(published.publishedAt instanceof Date);
    });

    test('relay ignores outbox rows belonging to a different SERVICE_NAME', async () => {
      const foreignId = randomUUID();
      const now = new Date();
      await adapter.insertRawOutbox({
        _id: foreignId,
        source: 'other-service',
        routingKey: 'task.completed',
        envelope: {
          id: foreignId,
          type: 'task',
          action: 'completed',
          version: 1,
          source: 'other-service',
          occurredAt: now.toISOString(),
          correlationId: foreignId,
          actor: { type: 'system', id: 'other-service' },
          data: makeTaskCompletedData(),
        },
        status: 'pending',
        attempts: 0,
        nextAttemptAt: null,
        lastError: null,
        lockedBy: null,
        lockedUntil: null,
        createdAt: now,
        publishedAt: null,
      });

      const app = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 25 },
      });

      let ownId = '';
      await app.runInTx(async () => {
        ownId = await app.publishTaskCompleted(makeTaskCompletedData());
      });

      await until(
        async () => {
          const rows = await adapter.listOutbox();
          return rows.find((r) => r._id === ownId)?.status === 'published';
        },
        5_000,
        20,
        'own event should be published',
      );
      await delay(100);

      const rows = await adapter.listOutbox();
      const foreign = rows.find((r) => r._id === foreignId);
      assert.ok(foreign);
      assert.equal(foreign.status, 'pending');

      const delivered = await adapter.listDelivered();
      assert.deepEqual(
        delivered.map((m) => m.envelope.id),
        [ownId],
      );
    });

    test('two relays concurrently publish each event exactly once with no duplicates in normal path', async () => {
      const count = 20;
      const writer = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      const expectedIds: string[] = [];
      for (let i = 0; i < count; i++) {
        await writer.runInTx(async () => {
          const id = await writer.publishTaskCompleted(makeTaskCompletedData());
          expectedIds.push(id);
        });
      }
      await closeTracked(writer);

      // Realistic publish latency forces both concurrent relays to overlap on the same pending backlog.
      adapter.setBrokerMode({ kind: 'ok', delayMs: 20 });

      const [relayA, relayB] = await Promise.all([
        bootTracked({
          serviceName: DEFAULT_SERVICE_NAME,
          relay: { intervalMs: 20, batchSize: 5, leaseMs: 5_000 },
        }),
        bootTracked({
          serviceName: DEFAULT_SERVICE_NAME,
          relay: { intervalMs: 20, batchSize: 5, leaseMs: 5_000 },
        }),
      ]);
      assert.notEqual(relayA.relayIndex, relayB.relayIndex);

      await until(
        async () => {
          const rows = await adapter.listOutbox();
          return (
            rows.length === count && rows.every((r) => r.status === 'published')
          );
        },
        15_000,
        25,
        'all 20 events should be published by concurrent relays',
      );

      // Give several extra poll intervals to catch late duplicate publishes.
      await delay(120);

      const delivered = await adapter.listDelivered();
      const deliveredIds = delivered.map((m) => m.envelope.id);
      assert.equal(
        delivered.length,
        count,
        `Expected ${count} delivered messages without duplicates, got ${delivered.length}`,
      );
      assert.equal(
        new Set(deliveredIds).size,
        count,
        'Every event ID must be published exactly once',
      );
      assert.deepEqual([...deliveredIds].sort(), [...expectedIds].sort());
      for (const msg of delivered) {
        assert.equal(msg.exchange, DEFAULT_EXCHANGE);
        assert.equal(msg.routingKey, 'task.completed');
        assert.equal(msg.headers['x-event-version'], 1);
      }
    });

    test('relay crash after broker publish before markPublished redelivers after lease expiry (at-least-once)', async () => {
      const writer = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      let eventId = '';
      await writer.runInTx(async () => {
        eventId = await writer.publishTaskCompleted(makeTaskCompletedData());
      });
      await closeTracked(writer);

      // Next booted instance gets relayIndex 1 (writer was 0).
      const crashedRelayIndex = writer.relayIndex + 1;
      adapter.setBrokerMode({
        kind: 'crash-relay-after-publish',
        relayIndex: crashedRelayIndex,
        eventId,
      });

      const crashedRelay = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 25, leaseMs: 250 },
      });
      assert.equal(crashedRelay.relayIndex, crashedRelayIndex);

      // Wait until the crashed relay delivers the first copy to the broker and hangs before markPublished.
      await until(
        async () => {
          const msgs = await adapter.listDelivered();
          return msgs.filter((m) => m.envelope.id === eventId).length >= 1;
        },
        5_000,
        20,
        'first relay must publish to broker before crashing',
      );

      // Outbox must NOT have been marked published before/during the crash.
      const midOutbox = await adapter.listOutbox();
      const midRow = midOutbox.find((r) => r._id === eventId);
      assert.ok(midRow);
      assert.equal(
        midRow.status,
        'pending',
        'event must remain pending when relay crashes before markPublished',
      );
      assert.equal(midRow.publishedAt ?? null, null);

      // Start a healthy second relay; once the 250ms lease expires, it must re-publish and mark published.
      await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 25, leaseMs: 250 },
      });

      const finalRow = await until(
        async () => {
          const rows = await adapter.listOutbox();
          const row = rows.find((r) => r._id === eventId);
          return row?.status === 'published' ? row : false;
        },
        5_000,
        20,
        'second relay should reclaim expired lease and mark event published',
      );

      assert.ok(finalRow.publishedAt instanceof Date);
      const deliveredForEvent = (await adapter.listDelivered()).filter(
        (m) => m.envelope.id === eventId,
      );
      assert.ok(
        deliveredForEvent.length >= 2,
        `Expected at-least-once redelivery (>= 2), got ${deliveredForEvent.length}`,
      );
    });

    test('broker failure stops batch, preserves per-source order, and delivers in exact order after recovery', async () => {
      const writer = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      const ids: string[] = [];
      for (let i = 0; i < 3; i++) {
        await writer.runInTx(async () => {
          ids.push(await writer.publishTaskCompleted(makeTaskCompletedData()));
        });
        await delay(5);
      }
      await closeTracked(writer);
      const [e1, e2, e3] = ids;

      adapter.setBrokerMode({
        kind: 'fail-on-event-id',
        eventId: e2,
        failCount: 2,
        errorMessage: 'broker-transient-failure',
      });

      await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: {
          intervalMs: 25,
          batchSize: 50,
          leaseMs: 5_000,
          maxBackoffMs: 180,
        },
      });

      // Wait until e1 succeeds and e2 records its first failure.
      await until(
        async () => {
          const rows = await adapter.listOutbox();
          const r1 = rows.find((r) => r._id === e1);
          const r2 = rows.find((r) => r._id === e2);
          return r1?.status === 'published' && (r2?.attempts ?? 0) >= 1;
        },
        5_000,
        15,
        'e1 should publish and e2 should fail at least once',
      );

      const snapshot = await adapter.listOutbox();
      const row2 = snapshot.find((r) => r._id === e2)!;
      const row3 = snapshot.find((r) => r._id === e3)!;
      assert.equal(row2.status, 'pending');
      assert.ok(row2.attempts >= 1);
      assert.ok(
        typeof row2.lastError === 'string' && row2.lastError.length > 0,
        'lastError must record broker failure',
      );
      assert.ok(
        row2.nextAttemptAt instanceof Date,
        'nextAttemptAt must be scheduled after failure',
      );

      // Critical ordering check: e3 must NOT have been published ahead of failed e2.
      assert.equal(
        row3.status,
        'pending',
        'e3 must remain pending while earlier event e2 is failing',
      );
      assert.equal(row3.attempts, 0);
      const midDeliveredIds = (await adapter.listDelivered()).map(
        (m) => m.envelope.id,
      );
      assert.equal(
        midDeliveredIds.includes(e3),
        false,
        'e3 must never overtake failed e2 on the broker',
      );

      // Once e2's two injected failures pass, all 3 must arrive in exact order [e1, e2, e3].
      await until(
        async () => {
          const rows = await adapter.listOutbox();
          return rows.length === 3 && rows.every((r) => r.status === 'published');
        },
        8_000,
        25,
        'all 3 events should finish publishing after transient failure recovers',
      );

      const deliveredOrder = (await adapter.listDelivered()).map(
        (m) => m.envelope.id,
      );
      assert.deepEqual(
        deliveredOrder,
        [e1, e2, e3],
        'events must arrive in strict per-source order',
      );
    });

    test('broker outage applies exponential backoff capped at maxBackoffMs and blocks subsequent events', async () => {
      const writer = await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      let f1 = '';
      let f2 = '';
      await writer.runInTx(async () => {
        f1 = await writer.publishTaskCompleted(makeTaskCompletedData());
      });
      await delay(5);
      await writer.runInTx(async () => {
        f2 = await writer.publishTaskCompleted(makeTaskCompletedData());
      });
      await closeTracked(writer);

      const maxBackoffMs = 2_200;
      adapter.setBrokerMode({ kind: 'down', errorMessage: 'ECONNREFUSED' });

      await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: {
          intervalMs: 30,
          batchSize: 50,
          leaseMs: 5_000,
          maxBackoffMs,
        },
      });

      // Attempt 1 failure (~1000ms backoff)
      const rowAttempt1 = await until(
        async () => {
          const row = (await adapter.listOutbox()).find((r) => r._id === f1);
          return row && row.attempts >= 1 ? row : false;
        },
        5_000,
        15,
        'first failure attempt should be recorded',
      );
      const t1 = Date.now();
      assert.equal(rowAttempt1.status, 'pending');
      assert.ok(rowAttempt1.nextAttemptAt instanceof Date);
      assert.ok(
        typeof rowAttempt1.lastError === 'string' &&
          rowAttempt1.lastError.length > 0,
      );
      const backoff1 = rowAttempt1.nextAttemptAt.getTime() - t1;
      assert.ok(
        backoff1 > 300 && backoff1 <= maxBackoffMs + 400,
        `Expected ~1s initial backoff, got ${backoff1}ms`,
      );

      // f2 must stay untouched behind f1 while broker is down.
      const f2After1 = (await adapter.listOutbox()).find((r) => r._id === f2)!;
      assert.equal(f2After1.attempts, 0);
      assert.equal((await adapter.listDelivered()).length, 0);

      // Attempt 2 failure (~2000ms backoff; must wait rather than retry every 30ms)
      const rowAttempt2 = await until(
        async () => {
          const row = (await adapter.listOutbox()).find((r) => r._id === f1);
          return row && row.attempts >= 2 ? row : false;
        },
        5_000,
        20,
        'second failure attempt should occur after initial backoff',
      );
      const t2 = Date.now();
      assert.ok(
        t2 - t1 >= 500,
        `Relay retried too fast (${t2 - t1}ms); backoff was not honored`,
      );
      assert.ok(rowAttempt2.nextAttemptAt instanceof Date);
      const backoff2 = rowAttempt2.nextAttemptAt.getTime() - t2;
      assert.ok(
        backoff2 > backoff1,
        `Expected exponential backoff growth (${backoff2}ms > ${backoff1}ms)`,
      );
      assert.ok(
        backoff2 <= maxBackoffMs + 400,
        `Backoff ${backoff2}ms exceeded maxBackoffMs ${maxBackoffMs}`,
      );

      // Attempt 3 failure (uncapped would be 4000ms; must cap at maxBackoffMs=2200ms)
      const rowAttempt3 = await until(
        async () => {
          const row = (await adapter.listOutbox()).find((r) => r._id === f1);
          return row && row.attempts >= 3 ? row : false;
        },
        6_000,
        25,
        'third failure attempt should occur after second backoff',
      );
      const t3 = Date.now();
      assert.ok(rowAttempt3.nextAttemptAt instanceof Date);
      const backoff3 = rowAttempt3.nextAttemptAt.getTime() - t3;
      assert.ok(
        backoff3 <= maxBackoffMs + 400,
        `Third backoff ${backoff3}ms exceeded maxBackoffMs cap ${maxBackoffMs}`,
      );

      // Broker recovers: both events must publish in order [f1, f2].
      adapter.setBrokerMode({ kind: 'ok' });
      await until(
        async () => {
          const rows = await adapter.listOutbox();
          return rows.length === 2 && rows.every((r) => r.status === 'published');
        },
        8_000,
        25,
        'events should publish after broker recovers',
      );

      assert.deepEqual(
        (await adapter.listDelivered()).map((m) => m.envelope.id),
        [f1, f2],
      );
    });

    test('event_outbox has a 7-day TTL index on publishedAt', async () => {
      await bootTracked({
        serviceName: DEFAULT_SERVICE_NAME,
        relay: { intervalMs: 60_000 },
      });

      const indexes = await adapter.listOutboxIndexes();
      const ttl = indexes.find(
        (idx) =>
          idx.key.publishedAt === 1 &&
          Object.keys(idx.key).length === 1 &&
          idx.expireAfterSeconds === SEVEN_DAYS_SECONDS,
      );
      assert.ok(
        ttl,
        `Expected TTL index { publishedAt: 1 } with expireAfterSeconds=${SEVEN_DAYS_SECONDS}, found ${JSON.stringify(indexes)}`,
      );
    });

    // =========================================================================
    // Group D: Boot-Time Validation Checks (E9, E13, Section 3)
    // Placed last so dynamically decorated invalid/duplicate classes cannot
    // pollute a global decorator registry for earlier runtime tests.
    // =========================================================================

    test('missing or blank SERVICE_NAME fails boot', async () => {
      for (const badName of [undefined, '', '   ']) {
        await assert.rejects(
          () =>
            bootTracked({
              serviceName: badName,
              relay: { intervalMs: 60_000 },
            }),
          `Expected boot failure when SERVICE_NAME=${JSON.stringify(badName)}`,
        );
      }
    });

    test('class decorated with @IntegrationEvent but omitted from forFeature fails boot', async () => {
      await assert.rejects(
        () =>
          bootTracked({
            serviceName: DEFAULT_SERVICE_NAME,
            omitRegisteredEvent: true,
            relay: { intervalMs: 60_000 },
          }),
        'Expected boot failure when an @IntegrationEvent class is missing from forFeature',
      );
    });

    test('invalid type, action, or version fails validation', async () => {
      const invalidCases = [
        { type: 'Task', action: 'completed', version: 1 },
        { type: 'time-entry', action: 'completed', version: 1 },
        { type: '1task', action: 'completed', version: 1 },
        { type: '_task', action: 'completed', version: 1 },
        { type: 'task.sub', action: 'completed', version: 1 },
        { type: '', action: 'completed', version: 1 },
        { type: 'task', action: 'Completed', version: 1 },
        { type: 'task', action: 'sub-mitted', version: 1 },
        { type: 'task', action: '2done', version: 1 },
        { type: 'task', action: '_done', version: 1 },
        { type: 'task', action: '', version: 1 },
        { type: 'task', action: 'completed', version: 0 },
        { type: 'task', action: 'completed', version: -1 },
        { type: 'task', action: 'completed', version: 1.5 },
        { type: 'task', action: 'completed', version: Number.NaN },
      ];

      for (const invalidMetadata of invalidCases) {
        await assert.rejects(
          () =>
            bootTracked({
              serviceName: DEFAULT_SERVICE_NAME,
              invalidMetadata,
              relay: { intervalMs: 60_000 },
            }),
          `Expected validation failure for ${JSON.stringify(invalidMetadata)}`,
        );
      }
    });

    test('duplicate (type, action, version) across two event classes fails boot', async () => {
      await assert.rejects(
        () =>
          bootTracked({
            serviceName: DEFAULT_SERVICE_NAME,
            duplicateRegistration: true,
            relay: { intervalMs: 60_000 },
          }),
        'Expected boot failure when two event classes share (type, action, version)',
      );
    });
  });
}

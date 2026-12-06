import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { plainToInstance } from 'class-transformer';
import { validateSync } from 'class-validator';
import type {
  BootOptions,
  BrokerMode,
  DeliveredMessage,
  EventEnvelope,
  EventMutant,
  EventPublishAdapter,
  OutboxIndexInfo,
  OutboxRecord,
  RequestContextValues,
  RunningInstance,
} from './contract';
import {
  DEFAULT_EXCHANGE,
  DEFAULT_SERVICE_NAME,
  LocalOnlyEvent,
  ROUTING_KEY_SEGMENT_RE,
  SEVEN_DAYS_SECONDS,
  TaskCompletedData,
  TaskCompletedV2Data,
  TimeEntrySubmittedData,
  clonePlain,
  delay,
} from './fixtures';

interface IntegrationEventMeta {
  type: string;
  action: string;
  version: number;
  data: new () => object;
}

const META_KEY = Symbol('reference:integration-event-meta');

class ReferenceEventOutsideTransactionError extends Error {
  constructor(eventName: string) {
    super(`Integration event ${eventName} must be published inside UnitOfWork.run()`);
    this.name = 'EventOutsideTransactionError';
  }
}

abstract class ReferenceBaseEvent<TData> {
  readonly id: string;
  readonly occurredAt: string;

  constructor(public readonly data: TData) {
    this.id = randomUUID();
    this.occurredAt = new Date().toISOString();
  }
}

function attachMeta(
  target: new (data: any) => any,
  meta: IntegrationEventMeta,
): void {
  (target as any)[META_KEY] = meta;
}

function readMeta(target: unknown): IntegrationEventMeta | undefined {
  if (typeof target !== 'function') return undefined;
  return (target as any)[META_KEY];
}

function validateMeta(meta: IntegrationEventMeta): void {
  if (
    typeof meta.type !== 'string' ||
    !ROUTING_KEY_SEGMENT_RE.test(meta.type)
  ) {
    throw new Error(`Invalid integration event type: ${String(meta.type)}`);
  }
  if (
    typeof meta.action !== 'string' ||
    !ROUTING_KEY_SEGMENT_RE.test(meta.action)
  ) {
    throw new Error(`Invalid integration event action: ${String(meta.action)}`);
  }
  if (!Number.isInteger(meta.version) || meta.version < 1) {
    throw new Error(
      `Invalid integration event version: ${String(meta.version)}`,
    );
  }
}

function referenceRoutingKeyOf(eventClass: unknown): string {
  const meta = readMeta(eventClass);
  if (!meta) {
    throw new Error('Class is not decorated with @IntegrationEvent');
  }
  validateMeta(meta);
  return `${meta.type}.${meta.action}`;
}

class RefTaskCompletedEvent extends ReferenceBaseEvent<TaskCompletedData> {}
attachMeta(RefTaskCompletedEvent, {
  type: 'task',
  action: 'completed',
  version: 1,
  data: TaskCompletedData,
});

class RefTaskCompletedV2Event extends ReferenceBaseEvent<TaskCompletedV2Data> {}
attachMeta(RefTaskCompletedV2Event, {
  type: 'task',
  action: 'completed',
  version: 2,
  data: TaskCompletedV2Data,
});

class RefTimeEntrySubmittedEvent extends ReferenceBaseEvent<TimeEntrySubmittedData> {}
attachMeta(RefTimeEntrySubmittedEvent, {
  type: 'time_entry',
  action: 'submitted_for_review',
  version: 1,
  data: TimeEntrySubmittedData,
});

interface TxState {
  domainOps: Array<{ key: string; value: string }>;
  outboxOps: OutboxRecord[];
  afterCommitCallbacks: Array<() => void | Promise<void>>;
}

function cloneRecord(record: OutboxRecord): OutboxRecord {
  return {
    ...record,
    envelope: {
      ...record.envelope,
      data: clonePlain(record.envelope.data),
    },
    nextAttemptAt: record.nextAttemptAt
      ? new Date(record.nextAttemptAt.getTime())
      : record.nextAttemptAt,
    lockedUntil: record.lockedUntil
      ? new Date(record.lockedUntil.getTime())
      : record.lockedUntil,
    createdAt: new Date(record.createdAt.getTime()),
    publishedAt: record.publishedAt
      ? new Date(record.publishedAt.getTime())
      : record.publishedAt,
  };
}

/**
 * Deliberately simple in-memory reference double of the event publishing design.
 * Supports optional EventMutant injection so mutation.spec.ts can verify the
 * conformance suite catches each broken implementation variant.
 */
export function createReferenceAdapter(
  mutant?: EventMutant,
): EventPublishAdapter {
  const requestAls = new AsyncLocalStorage<RequestContextValues>();
  const txAls = new AsyncLocalStorage<TxState>();

  let domainItems: Array<{ key: string; value: string }> = [];
  let outbox: OutboxRecord[] = [];
  let delivered: DeliveredMessage[] = [];
  let boundExchanges = new Set<string>();
  let outboxIndexes: OutboxIndexInfo[] = [];
  let brokerMode: BrokerMode = { kind: 'ok' };
  let failureCounts = new Map<string, number>();
  let nextRelayIndex = 0;

  async function brokerPublish(
    relayIndex: number,
    exchange: string,
    routingKey: string,
    envelope: EventEnvelope,
    headers: Record<string, unknown>,
    isClosed: () => boolean,
    registerParkRelease: (release: () => void) => void,
  ): Promise<void> {
    const mode = brokerMode;
    if (mode.kind === 'ok' && mode.delayMs) {
      await delay(mode.delayMs);
    }
    if (isClosed()) return;

    if (mode.kind === 'down') {
      throw new Error(mode.errorMessage ?? 'Broker unavailable');
    }

    if (mode.kind === 'fail-on-event-id' && envelope.id === mode.eventId) {
      const seen = failureCounts.get(envelope.id) ?? 0;
      if (seen < mode.failCount) {
        failureCounts.set(envelope.id, seen + 1);
        throw new Error(mode.errorMessage ?? 'Injected publish failure');
      }
    }

    // E4: non-mandatory publish succeeds even when no queue is bound to exchange.
    if (boundExchanges.has(exchange)) {
      delivered.push({
        exchange,
        routingKey,
        envelope: {
          ...envelope,
          data: clonePlain(envelope.data),
        },
        headers: { ...headers },
        receivedAt: Date.now(),
      });
    }

    if (
      mode.kind === 'crash-relay-after-publish' &&
      mode.relayIndex === relayIndex &&
      (!mode.eventId || mode.eventId === envelope.id)
    ) {
      // Simulate hard process crash right after broker confirm and before markPublished.
      await new Promise<void>((resolve) => {
        registerParkRelease(resolve);
      });
    }
  }

  return {
    name: mutant ? `reference[${mutant}]` : 'reference',
    EventOutsideTransactionError: ReferenceEventOutsideTransactionError,
    knownEvents: {
      TaskCompletedEvent: RefTaskCompletedEvent,
      TaskCompletedV2Event: RefTaskCompletedV2Event,
      TimeEntrySubmittedForReviewEvent: RefTimeEntrySubmittedEvent,
      PlainUnregisteredEvent: LocalOnlyEvent,
    },
    routingKeyOf: referenceRoutingKeyOf,

    async reset(): Promise<void> {
      domainItems = [];
      outbox = [];
      delivered = [];
      boundExchanges = new Set();
      outboxIndexes = [];
      brokerMode = { kind: 'ok' };
      failureCounts = new Map();
      nextRelayIndex = 0;
    },

    async boot(options: BootOptions = {}): Promise<RunningInstance> {
      const serviceName =
        'serviceName' in options ? options.serviceName : DEFAULT_SERVICE_NAME;
      const exchange = options.exchange ?? DEFAULT_EXCHANGE;
      const bindQueue = options.bindCatchAllQueue ?? true;

      // E9: SERVICE_NAME required at boot
      if (mutant !== 'ignore-missing-service-name') {
        if (typeof serviceName !== 'string' || serviceName.trim().length === 0) {
          throw new Error('SERVICE_NAME environment variable is required');
        }
      }
      const effectiveSource = (serviceName ?? '').trim() || 'unnamed-service';

      const decoratedClasses: Array<new (data: any) => any> = [
        RefTaskCompletedEvent,
        RefTaskCompletedV2Event,
        RefTimeEntrySubmittedEvent,
      ];

      if (options.invalidMetadata) {
        class InvalidEvent extends ReferenceBaseEvent<Record<string, unknown>> {}
        attachMeta(InvalidEvent, {
          ...options.invalidMetadata,
          data: TaskCompletedData,
        });
        decoratedClasses.push(InvalidEvent);
      }

      if (options.duplicateRegistration) {
        class DuplicateTaskCompletedEvent extends ReferenceBaseEvent<TaskCompletedData> {}
        attachMeta(DuplicateTaskCompletedEvent, {
          type: 'task',
          action: 'completed',
          version: 1,
          data: TaskCompletedData,
        });
        decoratedClasses.push(DuplicateTaskCompletedEvent);
      }

      const featureClasses = options.omitRegisteredEvent
        ? decoratedClasses.slice(1)
        : [...decoratedClasses];

      // Section 3 boot check: every @IntegrationEvent class must be registered via forFeature.
      const featureSet = new Set(featureClasses);
      for (const cls of decoratedClasses) {
        if (!featureSet.has(cls)) {
          throw new Error(
            `@IntegrationEvent class ${cls.name} is not registered in EventPublishModule.forFeature`,
          );
        }
      }

      // Section 3 boot check: valid naming/version and no duplicate (type, action, version).
      const seenTriples = new Set<string>();
      for (const cls of featureClasses) {
        const meta = readMeta(cls);
        if (!meta) {
          throw new Error(
            `Class ${cls.name} in EventPublishModule.forFeature lacks @IntegrationEvent`,
          );
        }
        validateMeta(meta);
        const triple = `${meta.type}.${meta.action}.v${meta.version}`;
        if (mutant !== 'allow-duplicate-event' && seenTriples.has(triple)) {
          throw new Error(`Duplicate integration event registration: ${triple}`);
        }
        seenTriples.add(triple);
      }

      // Ensure outbox indexes (Section 4: 7-day TTL on publishedAt).
      outboxIndexes =
        mutant === 'missing-ttl-index'
          ? [{ key: { _id: 1 } }, { key: { source: 1, status: 1, createdAt: 1 } }]
          : [
              { key: { _id: 1 } },
              { key: { source: 1, status: 1, createdAt: 1 } },
              {
                key: { publishedAt: 1 },
                expireAfterSeconds: SEVEN_DAYS_SECONDS,
              },
            ];

      if (bindQueue) {
        boundExchanges.add(exchange);
      } else {
        boundExchanges.delete(exchange);
      }

      const relayIndex = nextRelayIndex++;
      const relayId = `ref-relay-${relayIndex}-${randomUUID().slice(0, 8)}`;
      const intervalMs = options.relay?.intervalMs ?? 500;
      const batchSize = options.relay?.batchSize ?? 50;
      const leaseMs = options.relay?.leaseMs ?? 30_000;
      const maxBackoffMs = options.relay?.maxBackoffMs ?? 300_000;

      const localIntegration: Array<{
        id: string;
        data: unknown;
        handledAt: number;
      }> = [];
      const localUnregistered: Array<{ note: string; handledAt: number }> = [];

      let closed = false;
      let ticking = false;
      let crashed = false;
      const parkReleases: Array<() => void> = [];

      async function tick(): Promise<void> {
        if (closed || ticking || crashed) return;
        ticking = true;
        try {
          const now = Date.now();
          const sourcePending = outbox
            .filter(
              (r) => r.source === effectiveSource && r.status === 'pending',
            )
            .sort((a, b) => {
              const dt = a.createdAt.getTime() - b.createdAt.getTime();
              return dt !== 0 ? dt : a._id.localeCompare(b._id);
            });

          if (sourcePending.length === 0) return;

          const leased: OutboxRecord[] = [];
          for (const row of sourcePending) {
            if (leased.length >= batchSize) break;
            const leaseActive =
              mutant !== 'relay-no-lease' &&
              row.lockedUntil != null &&
              row.lockedUntil.getTime() > now;
            if (leaseActive) continue;

            const backedOff =
              row.nextAttemptAt != null && row.nextAttemptAt.getTime() > now;
            if (backedOff) {
              if (mutant === 'relay-skip-failed') continue;
              // Preserve per-source order: do not overtake a backed-off earlier event.
              break;
            }

            if (mutant !== 'relay-no-lease') {
              row.lockedBy = relayId;
              row.lockedUntil = new Date(now + leaseMs);
            }
            leased.push(row);
          }

          for (const row of leased) {
            if (closed || crashed) break;
            try {
              if (mutant === 'mark-before-publish') {
                row.status = 'published';
                row.publishedAt = new Date();
                row.lockedBy = null;
                row.lockedUntil = null;
              }

              await brokerPublish(
                relayIndex,
                exchange,
                row.routingKey,
                row.envelope,
                {
                  'x-rmq-event': 1,
                  'x-event-version': row.envelope.version,
                },
                () => closed,
                (release) => {
                  crashed = true;
                  parkReleases.push(release);
                },
              );

              if (closed || crashed) break;

              if (mutant !== 'mark-before-publish') {
                row.status = 'published';
                row.publishedAt = new Date();
                row.lockedBy = null;
                row.lockedUntil = null;
              }
            } catch (error) {
              if (mutant !== 'mark-before-publish') {
                row.attempts += 1;
                const backoff = Math.min(
                  1_000 * 2 ** (row.attempts - 1),
                  maxBackoffMs,
                );
                row.nextAttemptAt = new Date(Date.now() + backoff);
                row.lastError =
                  error instanceof Error ? error.message : String(error);
                row.lockedBy = null;
                row.lockedUntil = null;
              }
              if (mutant === 'relay-skip-failed') {
                continue;
              }
              // Release remaining leased rows in this batch so they retry in order later.
              const failedIdx = leased.indexOf(row);
              for (const rest of leased.slice(failedIdx + 1)) {
                if (rest.lockedBy === relayId) {
                  rest.lockedBy = null;
                  rest.lockedUntil = null;
                }
              }
              break;
            }
          }
        } finally {
          ticking = false;
        }
      }

      const timer = setInterval(() => {
        void tick();
      }, intervalMs);
      timer.unref?.();

      // Trigger an initial pass shortly after boot so short-lived tests don't waste an interval.
      if (intervalMs <= 1_000) {
        const kickoff = setTimeout(() => {
          void tick();
        }, 5);
        kickoff.unref?.();
      }

      async function publishRegistered(
        EventClass: new (data: any) => ReferenceBaseEvent<any>,
        rawData: object,
        ctx?: RequestContextValues,
      ): Promise<string> {
        const exec = async (): Promise<string> => {
          const meta = readMeta(EventClass)!;
          const activeTx = txAls.getStore();
          if (!activeTx && mutant !== 'allow-outside-tx') {
            throw new ReferenceEventOutsideTransactionError(EventClass.name);
          }

          // Validate event payload with class-validator on outbox write (Section 3).
          const dto = plainToInstance(meta.data, rawData);
          const errors = validateSync(dto, {
            whitelist: true,
            forbidNonWhitelisted: true,
          });
          if (errors.length > 0) {
            throw new Error(
              `Invalid event payload for ${EventClass.name}: ${errors.map((e) => e.property).join(', ')}`,
            );
          }

          const event = new EventClass(rawData);
          const reqCtx = requestAls.getStore();
          const correlationId = reqCtx?.requestId ?? event.id;
          const envelope: EventEnvelope = {
            id: event.id,
            type: meta.type,
            action: meta.action,
            version: meta.version,
            source: effectiveSource,
            occurredAt: event.occurredAt,
            correlationId,
            ...(reqCtx?.causationId !== undefined
              ? { causationId: reqCtx.causationId }
              : {}),
            actor: { type: 'system', id: effectiveSource },
            data: clonePlain(rawData),
          };
          const record: OutboxRecord = {
            _id: event.id,
            source: effectiveSource,
            routingKey: `${meta.type}.${meta.action}`,
            envelope,
            status: 'pending',
            attempts: 0,
            nextAttemptAt: null,
            lastError: null,
            lockedBy: null,
            lockedUntil: null,
            createdAt: new Date(),
            publishedAt: null,
          };

          if (mutant === 'outbox-outside-tx' || !activeTx) {
            outbox.push(record);
          } else {
            activeTx.outboxOps.push(record);
          }

          if (EventClass === RefTaskCompletedEvent) {
            const deliverLocal = () => {
              localIntegration.push({
                id: event.id,
                data: clonePlain(rawData),
                handledAt: Date.now(),
              });
            };
            if (activeTx) {
              activeTx.afterCommitCallbacks.push(deliverLocal);
            } else {
              deliverLocal();
            }
          }

          return event.id;
        };

        return ctx ? requestAls.run(ctx, exec) : exec();
      }

      async function runTx<T>(fn: () => Promise<T>): Promise<T> {
        const existing = txAls.getStore();
        if (existing) {
          // Nested uow.run() joins the outer transaction.
          return fn();
        }
        const tx: TxState = {
          domainOps: [],
          outboxOps: [],
          afterCommitCallbacks: [],
        };
        const result = await txAls.run(tx, fn);
        // Atomic commit: apply buffered writes, then run afterCommit hooks.
        domainItems.push(...tx.domainOps);
        outbox.push(...tx.outboxOps);
        for (const cb of tx.afterCommitCallbacks) {
          await cb();
        }
        return result;
      }

      return {
        relayIndex,
        runInTx<T>(fn: () => Promise<T>, ctx?: RequestContextValues): Promise<T> {
          return ctx
            ? requestAls.run(ctx, () => runTx(fn))
            : runTx(fn);
        },
        runNestedTx<T>(fn: () => Promise<T>): Promise<T> {
          return runTx(fn);
        },
        inTransaction(): boolean {
          return txAls.getStore() !== undefined;
        },
        afterCommit(cb: () => void | Promise<void>): void {
          const tx = txAls.getStore();
          if (!tx) throw new Error('afterCommit called outside transaction');
          tx.afterCommitCallbacks.push(cb);
        },
        async saveDomainItem(key: string, value: string): Promise<void> {
          const tx = txAls.getStore();
          if (tx) {
            tx.domainOps.push({ key, value });
          } else {
            domainItems.push({ key, value });
          }
        },
        async listDomainItems(): Promise<Array<{ key: string; value: string }>> {
          return domainItems.map((i) => ({ ...i }));
        },
        publishTaskCompleted(data, ctx) {
          return publishRegistered(RefTaskCompletedEvent, data, ctx);
        },
        publishTaskCompletedV2(data, ctx) {
          return publishRegistered(RefTaskCompletedV2Event, data, ctx);
        },
        publishTimeEntrySubmitted(data, ctx) {
          return publishRegistered(RefTimeEntrySubmittedEvent, data, ctx);
        },
        async publishLocalEvent(payload: { note: string }): Promise<void> {
          // E6: unregistered event goes to local CQRS handlers only, never outbox.
          const event = new LocalOnlyEvent(payload);
          localUnregistered.push({
            note: event.payload.note,
            handledAt: Date.now(),
          });
        },
        localIntegrationHandled() {
          return localIntegration.map((e) => ({ ...e }));
        },
        localUnregisteredHandled() {
          return localUnregistered.map((e) => ({ ...e }));
        },
        async close(): Promise<void> {
          closed = true;
          clearInterval(timer);
          while (parkReleases.length > 0) {
            parkReleases.pop()!();
          }
        },
      };
    },

    async listOutbox(): Promise<OutboxRecord[]> {
      return outbox.map(cloneRecord);
    },

    async insertRawOutbox(record: OutboxRecord): Promise<void> {
      outbox.push(cloneRecord(record));
    },

    async listOutboxIndexes(): Promise<OutboxIndexInfo[]> {
      return outboxIndexes.map((idx) => ({
        key: { ...idx.key },
        ...(idx.expireAfterSeconds !== undefined
          ? { expireAfterSeconds: idx.expireAfterSeconds }
          : {}),
      }));
    },

    async listDelivered(): Promise<DeliveredMessage[]> {
      return delivered.map((m) => ({
        ...m,
        envelope: {
          ...m.envelope,
          data: clonePlain(m.envelope.data),
        },
        headers: { ...m.headers },
      }));
    },

    setBrokerMode(mode: BrokerMode): void {
      brokerMode = mode;
      failureCounts = new Map();
    },

    async close(): Promise<void> {
      await this.reset();
    },
  };
}

import { instruments, meter, withProducerContext } from '@lib-infrastructure/observability';
import { randomUUID } from 'node:crypto';
import {
  Inject,
  Injectable,
  type BeforeApplicationShutdown,
  type OnModuleDestroy,
  type OnModuleInit,
} from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import {
  getDatabaseConnectionToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import {
  RabbitMQService,
  resolveRabbitMQOptions,
  type PublishEventOptions,
  type RmqEvent,
} from '@lib-infrastructure/rabbitmq';
import {
  EVENT_PUBLISH_OPTIONS,
  OUTBOX_COLLECTION,
  type OutboxRecord,
  type CommandEnvelope,
  type CommandTransport,
  type ResolvedEventPublishOptions,
} from './contracts';
import { EventRegistry } from './event-registry';
import { formatOutboxError, OutboxSafeLogger } from './safe-error';

interface EventTransport {
  publishCommand?: CommandTransport['publishCommand'];
  publishEvent(event: RmqEvent, options?: PublishEventOptions): Promise<void>;
}

/**
 * Relay FIFO ordering per (source, kind, destination):
 * 1. `createdAt` (millisecond precision assigned at registration) orders events
 *    chronologically across independent service instances.
 * 2. `seq` (per-process monotonic ObjectId) breaks same-millisecond ties within
 *    a process/transaction in exact publish order.
 * 3. `_id` provides a deterministic final tie-breaker.
 *
 * Same-millisecond events produced concurrently by different processes may
 * deliver in either order (acceptable for independent requests).
 */
const FIFO_SORT: Record<string, 1> = { createdAt: 1, seq: 1, _id: 1 };

@Injectable()
export class OutboxRelayService
  implements OnModuleInit, BeforeApplicationShutdown, OnModuleDestroy
{
  private readonly logger = new OutboxSafeLogger(OutboxRelayService.name);
  private readonly instanceId: string;
  private timer?: ReturnType<typeof setTimeout>;
  private inFlight?: Promise<number>;
  private stopping = false;
  /** Set when a partition published a full batch, so more rows are probably waiting. */
  private backlog = false;
  private transport?: EventTransport;
  private ownedRabbitMQ?: RabbitMQService;
  private readonly pendingGauge = meter('project-management').createObservableGauge('pm_outbox_pending');
  private pendingCount?: number;
  private pendingCheckedAt = -Infinity;
  private readonly observePending = async (result: { observe(value: number, attributes: { service: string }): void }) => {
    const collection = this.getOutboxCollection();
    if (!collection) return;
    if (Date.now() - this.pendingCheckedAt >= 15_000) {
      this.pendingCheckedAt = Date.now();
      try {
        // Configure event_outbox_source_status_fifo through index_configs; never scan for telemetry.
        this.pendingCount = await collection.countDocuments({ source: this.registry.source, status: 'pending' }, { hint: 'event_outbox_source_status_fifo', maxTimeMS: 2000 });
      } catch { return; }
    }
    if (this.pendingCount !== undefined) result.observe(this.pendingCount, { service: this.registry.source });
  };

  constructor(
    @Inject(EVENT_PUBLISH_OPTIONS)
    private readonly options: ResolvedEventPublishOptions,
    private readonly registry: EventRegistry,
    private readonly moduleRef: ModuleRef,
  ) {
    this.instanceId = `${registry.source || 'events'}:${process.pid}:${randomUUID()}`;
  }

  async onModuleInit(): Promise<void> {
    this.stopping = false;
    this.pendingGauge.addCallback(this.observePending);
    this.transport = this.resolveTransport();
    if (this.transport) {
      this.scheduleNextTick();
    }
  }

  async beforeApplicationShutdown(): Promise<void> {
    await this.stop();
  }

  async onModuleDestroy(): Promise<void> {
    await this.stop();
  }

  private async stop(): Promise<void> {
    this.stopping = true;
    this.pendingGauge.removeCallback(this.observePending);
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
    if (this.inFlight) {
      await this.inFlight.catch(() => undefined);
    }
    if (this.ownedRabbitMQ) {
      const owned = this.ownedRabbitMQ;
      this.ownedRabbitMQ = undefined;
      await owned.onApplicationShutdown().catch(() => undefined);
    }
  }

  private getOutboxCollection() {
    let connection: DatabaseConnection | undefined;
    try {
      connection = this.moduleRef.get<DatabaseConnection>(
        getDatabaseConnectionToken(this.options.connectionName),
        { strict: false },
      );
    } catch {
      return undefined;
    }
    return connection?.db?.collection<OutboxRecord>(OUTBOX_COLLECTION);
  }

  private resolveTransport(): EventTransport | undefined {
    try {
      const service = this.moduleRef.get<RabbitMQService>(RabbitMQService, {
        strict: false,
      });
      if (service) return service;
    } catch {
      // Fall through to env fallback.
    }
    if (process.env.RABBITMQ_URI?.trim()) {
      const resolved = resolveRabbitMQOptions({
        uri: process.env.RABBITMQ_URI,
        queue:
          process.env.RABBITMQ_QUEUE?.trim() ||
          `${this.registry.source}.events`,
        exchange: this.options.exchange,
      });
      this.ownedRabbitMQ = new RabbitMQService(resolved);
      return this.ownedRabbitMQ;
    }
    return undefined;
  }

  private scheduleNextTick(delayMs = this.options.relay.intervalMs): void {
    if (this.stopping) return;
    this.timer = setTimeout(async () => {
      this.timer = undefined;
      if (this.stopping) return;
      let next = this.options.relay.intervalMs;
      try {
        await this.processBatch();
        if (this.backlog) next = this.options.relay.backlogIntervalMs;
      } catch (error) {
        this.logger.warn('Outbox relay tick failed', {
          source: this.registry.source,
          ...formatOutboxError(error),
        });
      } finally {
        this.scheduleNextTick(next);
      }
    }, delayMs);
    this.timer.unref?.();
  }

  async processBatch(): Promise<number> {
    if (this.inFlight) return this.inFlight;
    const run = this.executeBatch();
    this.inFlight = run;
    try {
      return await run;
    } finally {
      if (this.inFlight === run) {
        this.inFlight = undefined;
      }
    }
  }

  private async executeBatch(): Promise<number> {
    if (this.stopping) return 0;
    const collection = this.getOutboxCollection();
    if (!collection) return 0;
    const transport = this.transport ?? this.resolveTransport();
    if (!transport) return 0;

    this.backlog = false;
    let published = 0;
    for (const kind of ['event', 'command'] as const) {
      const kindFilter = kind === 'event'
        ? { $or: [{ kind: 'event' as const }, { kind: { $exists: false } }] }
        : { kind };
      const destinations = await collection.distinct('destination', {
        source: this.registry.source, status: 'pending', ...kindFilter,
      });
      // Missing destination on legacy event rows means the configured event exchange.
      const partitions = new Set([
        ...(kind === 'event' ? [this.options.exchange] : []),
        ...destinations.filter((value): value is string => typeof value === 'string'),
      ]);
      for (const destination of partitions) {
        if (this.stopping) return published;
        published += await this.executePartition(kind, destination);
      }
    }
    return published;
  }

  private async executePartition(kind: 'event' | 'command', destination: string): Promise<number> {
    const collection = this.getOutboxCollection();
    const transport = this.transport ?? this.resolveTransport();
    if (!collection || !transport || this.stopping) return 0;
    // Each OR branch has point bounds for kind and destination in the FIFO index.
    // Merge old/new event rows in one sorted cursor so neither can overtake the other.
    const kinds = kind === 'event'
      ? [{ kind: 'event' as const }, { kind: { $exists: false } }]
      : [{ kind }];
    const destinations = kind === 'event' && destination === this.options.exchange
      ? [{ destination }, { destination: { $exists: false } }]
      : [{ destination }];
    const partition = {
      $or: kinds.flatMap(kindFilter =>
        destinations.map(destinationFilter => ({ ...kindFilter, ...destinationFilter })),
      ),
    };
    const source = this.registry.source;
    const now = new Date();
    const head = await collection.findOne(
      { source, status: 'pending', ...partition },
      { sort: FIFO_SORT },
    );
    if (!head) return 0;

    if (
      head.lockedUntil &&
      head.lockedUntil > now &&
      head.lockedBy !== this.instanceId
    ) {
      return 0;
    }
    if (head.nextAttemptAt && head.nextAttemptAt > now) {
      return 0;
    }

    const leaseUntil = new Date(now.getTime() + this.options.relay.leaseMs);
    const claimedHead = await collection.findOneAndUpdate(
      {
        _id: head._id,
        source,
        status: 'pending',
        nextAttemptAt: { $lte: now },
        $or: [
          { lockedUntil: null },
          { lockedUntil: { $lte: now } },
          { lockedBy: this.instanceId },
        ],
      },
      {
        $set: { lockedBy: this.instanceId, lockedUntil: leaseUntil },
      },
      { returnDocument: 'after' },
    );
    if (!claimedHead) return 0;

    const batch: OutboxRecord[] = [claimedHead];
    const remainingCapacity = this.options.relay.batchSize - 1;
    if (remainingCapacity > 0) {
      const candidates = await collection
        .find({
          source,
          status: 'pending',
          _id: { $ne: claimedHead._id },
          ...partition,
        })
        .sort(FIFO_SORT)
        .limit(remainingCapacity)
        .toArray();

      const leaseableIds: string[] = [];
      for (const candidate of candidates) {
        if (candidate.nextAttemptAt && candidate.nextAttemptAt > now) break;
        if (
          candidate.lockedUntil &&
          candidate.lockedUntil > now &&
          candidate.lockedBy !== this.instanceId
        ) {
          break;
        }
        leaseableIds.push(candidate._id);
      }

      if (leaseableIds.length > 0) {
        await collection.updateMany(
          {
            _id: { $in: leaseableIds },
            source,
            status: 'pending',
            nextAttemptAt: { $lte: now },
            $or: [
              { lockedUntil: null },
              { lockedUntil: { $lte: now } },
              { lockedBy: this.instanceId },
            ],
          },
          {
            $set: { lockedBy: this.instanceId, lockedUntil: leaseUntil },
          },
        );
        const leased = await collection
          .find({
            _id: { $in: leaseableIds },
            lockedBy: this.instanceId,
            status: 'pending',
          })
          .sort(FIFO_SORT)
          .toArray();
        const leasedById = new Map(leased.map((doc) => [doc._id, doc]));
        for (const id of leaseableIds) {
          const doc = leasedById.get(id);
          if (!doc) break;
          batch.push(doc);
        }
      }
    }

    let publishedCount = 0;
    let leaseExpiresAt = leaseUntil.getTime();
    for (let i = 0; i < batch.length; i++) {
      const doc = batch[i];
      if (this.stopping) {
        const unattempted = batch.slice(i).map((item) => item._id);
        await this.releaseLeases(collection, source, unattempted);
        break;
      }

      // Renew only once half the lease is used: while it is unexpired no other relay can
      // take these rows, and the guarded settle below still detects lost ownership.
      const checkNow = new Date();
      const remainingIds = batch.slice(i + 1).map((item) => item._id);
      if (leaseExpiresAt - checkNow.getTime() <= this.options.relay.leaseMs / 2) {
        const renewedUntil = new Date(
          checkNow.getTime() + this.options.relay.leaseMs,
        );
        const renewed = await collection.updateMany(
          {
            _id: { $in: [doc._id, ...remainingIds] },
            source,
            status: 'pending',
            lockedBy: this.instanceId,
            lockedUntil: { $gt: checkNow },
          },
          { $set: { lockedUntil: renewedUntil } },
        );
        if (renewed.matchedCount !== remainingIds.length + 1) break;
        leaseExpiresAt = renewedUntil.getTime();
      }

      try {
        await withProducerContext(doc.traceContext, async () => {
          if (doc.kind === 'command') {
            if (!transport.publishCommand) throw new Error('Command transport is unavailable');
            await transport.publishCommand(doc.envelope as CommandEnvelope, { queue: doc.destination ?? doc.routingKey, traceContext: doc.traceContext ?? {} });
          } else {
            await transport.publishEvent(doc.envelope as RmqEvent, {
              exchange: doc.destination ?? this.options.exchange,
              mandatory: false,
              traceContext: doc.traceContext ?? {},
            });
          }
        });
        instruments().outboxPublishLag.record(Math.max(0, Date.now() - doc.createdAt.getTime()) / 1000, { service: source });
        const settleNow = new Date();
        const settled = await collection.updateOne(
          {
            _id: doc._id,
            source,
            status: 'pending',
            lockedBy: this.instanceId,
            lockedUntil: { $gt: settleNow },
          },
          {
            $set: {
              status: 'published',
              publishedAt: settleNow,
              lockedBy: null,
              lockedUntil: null,
              lastError: null,
            },
          },
        );
        if (settled.matchedCount === 0) {
          // Lease expired or ownership lost while publish was in flight; stop batch.
          break;
        }
        publishedCount++;
      } catch (error) {
        const failNow = new Date();
        const attempts = doc.attempts + 1;
        const safeError = formatOutboxError(error, {
          attempt: attempts,
          at: failNow,
        });
        this.logger.warn('Outbox publish failed', {
          eventId: doc._id,
          source,
          routingKey: doc.routingKey,
          ...safeError,
        });
        const backoffMs = Math.min(
          this.options.relay.baseBackoffMs * 2 ** (attempts - 1),
          this.options.relay.maxBackoffMs,
        );
        const updated = await collection.updateOne(
          {
            _id: doc._id,
            source,
            status: 'pending',
            lockedBy: this.instanceId,
            lockedUntil: { $gt: failNow },
          },
          {
            $set: {
              attempts,
              nextAttemptAt: new Date(failNow.getTime() + backoffMs),
              lastError: safeError,
              lockedBy: null,
              lockedUntil: null,
            },
          },
        );
        if (updated.matchedCount > 0) {
          await this.releaseLeases(collection, source, remainingIds);
        }
        break;
      }
    }

    if (publishedCount === this.options.relay.batchSize) this.backlog = true;
    return publishedCount;
  }

  private async releaseLeases(
    collection: {
      updateMany(filter: any, update: any): Promise<unknown>;
    },
    source: string,
    ids: string[],
  ): Promise<void> {
    if (ids.length === 0) return;
    await collection.updateMany(
      {
        _id: { $in: ids },
        source,
        lockedBy: this.instanceId,
        lockedUntil: { $gt: new Date() },
        status: 'pending',
      },
      {
        $set: { lockedBy: null, lockedUntil: null },
      },
    );
  }
}

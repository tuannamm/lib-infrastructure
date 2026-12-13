import { currentTraceContext } from '@lib-infrastructure/observability';
import { Inject, Injectable } from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import type { IEvent, IEventPublisher } from '@nestjs/cqrs';
import { isValidEventActor } from '@lib-infrastructure/core';
import {
  UnitOfWork,
  getDatabaseConnectionToken,
  getUnitOfWorkToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import { eventRoutingKey } from '@lib-infrastructure/rabbitmq';
import { Types } from 'mongoose';
import { BaseEvent } from './base-event';
import {
  EVENT_PUBLISH_OPTIONS,
  OUTBOX_COLLECTION,
  type ActivityBlock,
  type EventActor,
  type EventEnvelope,
  type OutboxRecord,
  type ResolvedEventPublishOptions,
} from './contracts';
import { EventOutsideTransactionError, EventValidationError } from './errors';
import { EventRegistry } from './event-registry';
import {
  getIntegrationEventMetadata,
  type IntegrationEventMetadata,
} from './integration-event';
import {
  validateActivityBlock,
  validateEventData,
} from './validate-data';

const OUTBOX_INSERT_BATCH = 1000;

interface PreparedEvent {
  event: BaseEvent;
  record: OutboxRecord;
}

/**
 * Custom CQRS IEventPublisher installed by EventPublishModule.
 *
 * Unregistered events dispatch locally via the default CQRS publisher (E6).
 * Registered @IntegrationEvent publications execute synchronously at publish()
 * call time:
 *   1. Enforce an active UnitOfWork transaction (throws EventOutsideTransactionError synchronously).
 *   2. Validate event.data synchronously with class-validator (throws EventValidationError).
 *   3. Enlist outbox persistence in UnitOfWork.beforeCommit() (flushed with the active
 *      MongoDB session before commit) and local CQRS dispatch in UnitOfWork.afterCommit().
 *
 * Callers inside uow.run(...) do NOT need to await eventBus.publish(event).
 */
@Injectable()
export class OutboxEventPublisher implements IEventPublisher<IEvent> {
  private fallback?: IEventPublisher<IEvent>;

  constructor(
    @Inject(EVENT_PUBLISH_OPTIONS)
    private readonly options: ResolvedEventPublishOptions,
    private readonly registry: EventRegistry,
    private readonly moduleRef: ModuleRef,
  ) {}

  setFallbackPublisher(publisher: IEventPublisher<IEvent>): void {
    this.fallback = publisher;
  }

  publish<TEvent extends IEvent>(
    event: TEvent,
    dispatcherContext?: unknown,
    asyncContext?: any,
  ): any {
    const meta = this.integrationMetadata(event);
    if (!meta) {
      return this.fallback?.publish(event, dispatcherContext, asyncContext);
    }

    this.enlist(
      [this.prepare(event as unknown as BaseEvent, meta)],
      dispatcherContext,
      asyncContext,
    );
  }

  /** Metadata of a registered integration event; undefined for local events. */
  private integrationMetadata(
    event: unknown,
  ): IntegrationEventMetadata | undefined {
    const ctor = (event as object | null | undefined)?.constructor;
    const meta = ctor ? this.registry.getMetadata(ctor) : undefined;
    if (!meta && ctor && getIntegrationEventMetadata(ctor)) {
      throw new Error(
        `Integration event "${ctor.name}" is decorated with @IntegrationEvent but not registered via EventPublishModule.forFeature()`,
      );
    }
    return meta;
  }

  publishAll<TEvent extends IEvent>(
    events: TEvent[],
    dispatcherContext?: unknown,
    asyncContext?: any,
  ): any {
    if (!events || events.length === 0) return;
    // All integration events are validated first and persisted with one
    // insert per OUTBOX_INSERT_BATCH, so large batches cost few round trips.
    const batch: PreparedEvent[] = [];
    for (const event of events) {
      const meta = this.integrationMetadata(event);
      if (meta)
        batch.push(this.prepare(event as unknown as BaseEvent, meta));
      else this.fallback?.publish(event, dispatcherContext, asyncContext);
    }
    if (batch.length) this.enlist(batch, dispatcherContext, asyncContext);
  }

  private resolveUnitOfWork(): UnitOfWork | undefined {
    try {
      return this.moduleRef.get<UnitOfWork>(
        getUnitOfWorkToken(this.options.connectionName),
        { strict: false },
      );
    } catch {
      return undefined;
    }
  }

  private prepare(
    event: BaseEvent,
    meta: IntegrationEventMetadata,
  ): PreparedEvent {
    const uow = this.resolveUnitOfWork();
    const session = uow?.inTransaction() ? uow.currentSession() : undefined;
    if (!uow || !uow.inTransaction() || !session) {
      throw new EventOutsideTransactionError(event.constructor?.name);
    }

    const eventName = event.constructor?.name || `${meta.type}.${meta.action}`;
    const validatedData = validateEventData(eventName, meta.data, event.data);

    let actor: EventActor;
    const rawActor: unknown = event.actor;
    if (isValidEventActor(rawActor)) {
      actor = { type: rawActor.type, id: rawActor.id };
    } else if (
      rawActor &&
      typeof rawActor === 'object' &&
      (rawActor as { type?: unknown }).type === 'system'
    ) {
      actor = { type: 'system', id: this.registry.source };
    } else {
      throw new EventValidationError(eventName, ['actor']);
    }

    let activity: ActivityBlock | undefined;
    if (meta.activity !== undefined || event.activity !== undefined) {
      activity = validateActivityBlock(eventName, event.activity);
    }

    const envelope: EventEnvelope = {
      id: event.id,
      type: meta.type,
      action: meta.action,
      version: meta.version,
      source: this.registry.source,
      occurredAt: event.occurredAt,
      correlationId: event.correlationId,
      ...(event.causationId !== undefined
        ? { causationId: event.causationId }
        : {}),
      actor,
      ...(activity !== undefined ? { activity } : {}),
      data: validatedData,
    };

    try {
      eventRoutingKey(envelope);
    } catch {
      throw new EventValidationError(eventName, ['envelope']);
    }

    const now = new Date();
    const record: OutboxRecord = {
      traceContext: currentTraceContext(),
      _id: envelope.id,
      kind: 'event',
      destination: this.options.exchange,
      seq: new Types.ObjectId(),
      source: this.registry.source,
      routingKey: `${meta.type}.${meta.action}`,
      envelope,
      status: 'pending',
      attempts: 0,
      nextAttemptAt: now,
      lastError: null,
      lockedBy: null,
      lockedUntil: null,
      createdAt: now,
      publishedAt: null,
    };

    return { event, record };
  }

  private enlist(
    batch: PreparedEvent[],
    dispatcherContext?: unknown,
    asyncContext?: any,
  ): void {
    // prepare() proved a transaction is active in this call stack.
    const uow = this.resolveUnitOfWork()!;
    uow.beforeCommit(async () => {
      const activeSession = uow.currentSession();
      if (!uow.inTransaction() || !activeSession) {
        throw new EventOutsideTransactionError(
          batch[0].event.constructor?.name,
        );
      }
      const connection = this.moduleRef.get<DatabaseConnection>(
        getDatabaseConnectionToken(this.options.connectionName),
        { strict: false },
      );
      const db = connection?.db;
      if (!db) {
        throw new Error(
          'Database connection is not available for event_outbox insertion',
        );
      }
      const outbox = db.collection<OutboxRecord>(OUTBOX_COLLECTION);
      if (batch.length === 1) {
        await outbox.insertOne(batch[0].record, { session: activeSession });
        return;
      }
      // Bounded commands stay within the connection's socket timeout.
      for (let i = 0; i < batch.length; i += OUTBOX_INSERT_BATCH)
        await outbox.insertMany(
          batch.slice(i, i + OUTBOX_INSERT_BATCH).map((item) => item.record),
          { session: activeSession },
        );
    });

    uow.afterCommit(() => {
      for (const { event } of batch)
        this.fallback?.publish(
          event as unknown as IEvent,
          dispatcherContext,
          asyncContext,
        );
    });
  }
}

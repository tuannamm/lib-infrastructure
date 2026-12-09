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
  type ApprovalBlock,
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
  validateApprovalBlock,
  validateEventData,
} from './validate-data';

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
    const ctor = (event as object | null | undefined)?.constructor;
    const meta = ctor ? this.registry.getMetadata(ctor) : undefined;
    if (!meta) {
      if (ctor && getIntegrationEventMetadata(ctor)) {
        throw new Error(
          `Integration event "${ctor.name}" is decorated with @IntegrationEvent but not registered via EventPublishModule.forFeature()`,
        );
      }
      return this.fallback?.publish(event, dispatcherContext, asyncContext);
    }

    this.enlistIntegrationEvent(
      event as unknown as BaseEvent,
      meta,
      dispatcherContext,
      asyncContext,
    );
  }

  publishAll<TEvent extends IEvent>(
    events: TEvent[],
    dispatcherContext?: unknown,
    asyncContext?: any,
  ): any {
    if (!events || events.length === 0) return;
    for (const event of events) {
      this.publish(event, dispatcherContext, asyncContext);
    }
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

  private enlistIntegrationEvent(
    event: BaseEvent,
    meta: IntegrationEventMetadata,
    dispatcherContext?: unknown,
    asyncContext?: any,
  ): void {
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

    let approval: ApprovalBlock | undefined;
    if (meta.approval !== undefined || event.approval !== undefined) {
      approval = validateApprovalBlock(eventName, event.approval);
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
      ...(approval !== undefined ? { approval } : {}),
      data: validatedData,
    };

    try {
      eventRoutingKey(envelope);
    } catch {
      throw new EventValidationError(eventName, ['envelope']);
    }

    const now = new Date();
    const record: OutboxRecord = {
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

    uow.beforeCommit(async () => {
      const activeSession = uow.currentSession();
      if (!uow.inTransaction() || !activeSession) {
        throw new EventOutsideTransactionError(event.constructor?.name);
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
      await db
        .collection<OutboxRecord>(OUTBOX_COLLECTION)
        .insertOne(record, { session: activeSession });
    });

    uow.afterCommit(() => {
      this.fallback?.publish(
        event as unknown as IEvent,
        dispatcherContext,
        asyncContext,
      );
    });
  }
}

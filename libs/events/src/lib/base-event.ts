import { randomUUID } from 'node:crypto';
import {
  isValidEventActor,
  RequestContext,
  type ActivityBlock,
  type ApprovalBlock,
  type EventActor,
} from '@lib-infrastructure/core';
import { getIntegrationEventMetadata } from './integration-event';

export abstract class BaseEvent<TData = unknown> {
  readonly id: string;
  readonly type: string;
  readonly action: string;
  readonly version: number;
  readonly source: string;
  readonly occurredAt: string;
  readonly correlationId: string;
  readonly causationId?: string;
  readonly actor: EventActor;
  readonly activity?: ActivityBlock;
  readonly approval?: ApprovalBlock;
  readonly data: TData;

  constructor(data: TData) {
    const meta = getIntegrationEventMetadata(this.constructor);
    const id = randomUUID();
    const ctx = RequestContext.current();
    const requestId = ctx?.requestId?.trim();
    const causationId = ctx?.causationId?.trim();
    const serviceName = process.env.SERVICE_NAME?.trim() ?? '';

    this.id = id;
    this.type = meta?.type ?? '';
    this.action = meta?.action ?? '';
    this.version = meta?.version ?? 0;
    this.source = serviceName;
    this.occurredAt = new Date().toISOString();
    this.correlationId = requestId && requestId.length > 0 ? requestId : id;
    if (causationId && causationId.length > 0) {
      this.causationId = causationId;
    }
    this.actor = isValidEventActor(ctx?.actor)
      ? { type: ctx.actor.type, id: ctx.actor.id }
      : { type: 'system', id: serviceName };
    this.data = data;
    if (typeof meta?.activity === 'function') {
      try {
        this.activity = meta.activity(data);
      } catch {
        // Leave activity unset so publish-time validation raises EventValidationError.
      }
    }
    if (typeof meta?.approval === 'function') {
      try {
        this.approval = meta.approval(data);
      } catch {
        // Leave approval unset so publish-time validation raises EventValidationError.
      }
    }
  }
}

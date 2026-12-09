import { randomUUID } from 'node:crypto';
import { RequestContext, isValidEventActor, type EventActor } from '@lib-infrastructure/core';
import { getOutgoingCommandMetadata } from './outgoing-command';

export abstract class BaseCommand<TData = unknown> {
  readonly id: string;
  readonly pattern: string;
  readonly version: number;
  readonly source: string;
  readonly target: string;
  readonly occurredAt: string;
  readonly correlationId: string;
  readonly causationId?: string;
  readonly actor: EventActor;
  readonly data: TData;
  constructor(data: TData) {
    const meta = getOutgoingCommandMetadata(this.constructor);
    const ctx = RequestContext.current();
    this.id = randomUUID();
    this.pattern = meta?.pattern ?? '';
    this.version = meta?.version ?? 0;
    this.target = meta?.target ?? '';
    this.source = process.env.SERVICE_NAME?.trim() ?? '';
    this.occurredAt = new Date().toISOString();
    this.correlationId = ctx?.requestId?.trim() || this.id;
    if (ctx?.causationId?.trim()) this.causationId = ctx.causationId.trim();
    this.actor = isValidEventActor(ctx?.actor)
      ? { type: ctx.actor.type, id: ctx.actor.id }
      : { type: 'system', id: this.source };
    this.data = data;
  }
}

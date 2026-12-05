import { randomUUID } from 'node:crypto';
import { RequestContext } from '@lib-infrastructure/core';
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
  readonly data: TData;

  constructor(data: TData) {
    const meta = getIntegrationEventMetadata(this.constructor);
    const id = randomUUID();
    const ctx = RequestContext.current();
    const requestId = ctx?.requestId?.trim();
    const causationId = ctx?.causationId?.trim();

    this.id = id;
    this.type = meta?.type ?? '';
    this.action = meta?.action ?? '';
    this.version = meta?.version ?? 0;
    this.source = process.env.SERVICE_NAME?.trim() ?? '';
    this.occurredAt = new Date().toISOString();
    this.correlationId = requestId && requestId.length > 0 ? requestId : id;
    if (causationId && causationId.length > 0) {
      this.causationId = causationId;
    }
    this.data = data;
  }
}

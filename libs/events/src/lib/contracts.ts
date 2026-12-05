import type { Types } from 'mongoose';
import type { RmqEvent } from '@lib-infrastructure/rabbitmq';
import type { OutboxLastError } from './safe-error';

export const OUTBOX_COLLECTION = 'event_outbox';
export const EVENT_PUBLISH_OPTIONS = Symbol('EVENT_PUBLISH_OPTIONS');

export const OUTBOX_TTL_SECONDS = 7 * 24 * 60 * 60;
export const DEFAULT_EXCHANGE = 'pm.events';
export const DEFAULT_RELAY_INTERVAL_MS = 500;
export const DEFAULT_RELAY_BATCH_SIZE = 50;
export const DEFAULT_RELAY_LEASE_MS = 30_000;
export const DEFAULT_RELAY_MAX_BACKOFF_MS = 300_000;
export const DEFAULT_RELAY_BASE_BACKOFF_MS = 1_000;

export interface EventEnvelope<TData = unknown> extends RmqEvent<TData> {
  version: number;
}

export type OutboxStatus = 'pending' | 'published';

export interface OutboxRecord<TData = unknown> {
  _id: string;
  seq?: Types.ObjectId;
  source: string;
  routingKey: string;
  envelope: EventEnvelope<TData>;
  status: OutboxStatus;
  attempts: number;
  nextAttemptAt: Date;
  lastError: OutboxLastError | null;
  lockedBy: string | null;
  lockedUntil: Date | null;
  createdAt: Date;
  publishedAt: Date | null;
}

export interface EventRelayOptions {
  intervalMs?: number;
  batchSize?: number;
  leaseMs?: number;
  maxBackoffMs?: number;
  baseBackoffMs?: number;
}

export interface EventPublishModuleOptions {
  exchange?: string;
  connectionName?: string;
  relay?: EventRelayOptions;
}

export interface ResolvedEventPublishOptions {
  exchange: string;
  connectionName?: string;
  relay: Required<EventRelayOptions>;
}

function positiveInt(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`EventPublishModule ${name} must be a positive integer`);
  }
  return value;
}

function hasControlChar(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) <= 0x1f) return true;
  }
  return false;
}

export function resolveEventPublishOptions(
  options: EventPublishModuleOptions = {},
): ResolvedEventPublishOptions {
  const exchange = options.exchange ?? DEFAULT_EXCHANGE;
  if (
    typeof exchange !== 'string' ||
    !exchange.trim() ||
    exchange.startsWith('amq.') ||
    Buffer.byteLength(exchange) > 255 ||
    hasControlChar(exchange)
  ) {
    throw new Error(
      'EventPublishModule exchange must be a nonempty, non-reserved AMQP name',
    );
  }
  const relay = options.relay ?? {};
  return {
    exchange,
    connectionName: options.connectionName,
    relay: {
      intervalMs: positiveInt(
        'relay.intervalMs',
        relay.intervalMs ?? DEFAULT_RELAY_INTERVAL_MS,
      ),
      batchSize: positiveInt(
        'relay.batchSize',
        relay.batchSize ?? DEFAULT_RELAY_BATCH_SIZE,
      ),
      leaseMs: positiveInt(
        'relay.leaseMs',
        relay.leaseMs ?? DEFAULT_RELAY_LEASE_MS,
      ),
      maxBackoffMs: positiveInt(
        'relay.maxBackoffMs',
        relay.maxBackoffMs ?? DEFAULT_RELAY_MAX_BACKOFF_MS,
      ),
      baseBackoffMs: positiveInt(
        'relay.baseBackoffMs',
        relay.baseBackoffMs ?? DEFAULT_RELAY_BASE_BACKOFF_MS,
      ),
    },
  };
}

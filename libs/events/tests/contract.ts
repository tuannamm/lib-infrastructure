import type {
  ActivityBlock,
  ApprovalBlock,
  EventActor,
} from '@lib-infrastructure/core';

export interface EventEnvelope<TData = object> {
  id: string;
  type: string;
  action: string;
  version: number;
  source: string;
  occurredAt: string;
  correlationId: string;
  causationId?: string;
  actor: EventActor;
  activity?: ActivityBlock;
  approval?: ApprovalBlock;
  data: TData;
}

export interface OutboxRecord {
  _id: string;
  source: string;
  routingKey: string;
  envelope: EventEnvelope;
  status: 'pending' | 'published';
  attempts: number;
  nextAttemptAt?: Date | null;
  lastError?: string | null;
  lockedBy?: string | null;
  lockedUntil?: Date | null;
  createdAt: Date;
  publishedAt?: Date | null;
}

export interface DeliveredMessage {
  exchange: string;
  routingKey: string;
  envelope: EventEnvelope;
  headers: Record<string, unknown>;
  receivedAt: number;
}

export interface OutboxIndexInfo {
  key: Record<string, number>;
  expireAfterSeconds?: number;
}

export interface RelayOptions {
  intervalMs?: number;
  batchSize?: number;
  leaseMs?: number;
  maxBackoffMs?: number;
}

export interface RequestContextValues {
  requestId?: string;
  causationId?: string;
}

export type BrokerMode =
  | { kind: 'ok'; delayMs?: number }
  | { kind: 'down'; errorMessage?: string }
  | {
      kind: 'fail-on-event-id';
      eventId: string;
      failCount: number;
      errorMessage?: string;
    }
  | {
      kind: 'crash-relay-after-publish';
      relayIndex: number;
      eventId?: string;
    };

export type EventMutant =
  | 'outbox-outside-tx'
  | 'relay-no-lease'
  | 'relay-skip-failed'
  | 'allow-outside-tx'
  | 'mark-before-publish'
  | 'missing-ttl-index'
  | 'ignore-missing-service-name'
  | 'allow-duplicate-event';

export interface BootOptions {
  /** Sets process.env.SERVICE_NAME; pass undefined to unset it. */
  serviceName?: string;
  exchange?: string;
  relay?: RelayOptions;
  /** Default true; set false to verify non-mandatory publish with zero bound queues. */
  bindCatchAllQueue?: boolean;
  /** Registers two distinct event classes with identical (type, action, version). */
  duplicateRegistration?: boolean;
  /** Omits an @IntegrationEvent-decorated class from EventPublishModule.forFeature. */
  omitRegisteredEvent?: boolean;
  /** Registers an event class with custom (potentially invalid) metadata. */
  invalidMetadata?: { type: string; action: string; version: number };
}

export interface RunningInstance {
  readonly relayIndex: number;
  runInTx<T>(fn: () => Promise<T>, ctx?: RequestContextValues): Promise<T>;
  runNestedTx<T>(fn: () => Promise<T>): Promise<T>;
  inTransaction(): boolean;
  afterCommit(cb: () => void | Promise<void>): void;
  saveDomainItem(key: string, value: string): Promise<void>;
  listDomainItems(): Promise<Array<{ key: string; value: string }>>;
  publishTaskCompleted(
    data: object,
    ctx?: RequestContextValues,
  ): Promise<string>;
  publishTaskCompletedV2(
    data: object,
    ctx?: RequestContextValues,
  ): Promise<string>;
  publishTimeEntrySubmitted(
    data: object,
    ctx?: RequestContextValues,
  ): Promise<string>;
  publishLocalEvent(payload: { note: string }): Promise<void>;
  localIntegrationHandled(): Array<{
    id: string;
    data: unknown;
    handledAt: number;
  }>;
  localUnregisteredHandled(): Array<{ note: string; handledAt: number }>;
  close(): Promise<void>;
}

export interface KnownEventClasses {
  TaskCompletedEvent: new (data: any) => any;
  TaskCompletedV2Event: new (data: any) => any;
  TimeEntrySubmittedForReviewEvent: new (data: any) => any;
  PlainUnregisteredEvent: new (data: any) => any;
}

export interface EventPublishAdapter {
  readonly name: string;
  readonly EventOutsideTransactionError: new (...args: any[]) => Error;
  readonly knownEvents: KnownEventClasses;
  routingKeyOf(eventClass: unknown): string;
  /** Reset DB collections, broker queues/deliveries, and broker mode between tests. */
  reset(): Promise<void>;
  /** Boot a configured instance; rejects on boot validation errors. */
  boot(options?: BootOptions): Promise<RunningInstance>;
  /** Read raw documents from the 'event_outbox' collection. */
  listOutbox(): Promise<OutboxRecord[]>;
  /** Insert a raw document into 'event_outbox' (for source-isolation tests). */
  insertRawOutbox(record: OutboxRecord): Promise<void>;
  /** Inspect indexes declared on 'event_outbox'. */
  listOutboxIndexes(): Promise<OutboxIndexInfo[]>;
  /** Messages delivered to the catch-all '#' queue on the exchange. */
  listDelivered(): Promise<DeliveredMessage[]>;
  /** Control simulated broker latency, outage, per-event failures, or crash-after-publish. */
  setBrokerMode(mode: BrokerMode): void;
  /** Release all resources and tear down containers. */
  close(): Promise<void>;
}

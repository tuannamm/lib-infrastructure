import {
  Injectable,
  type CallHandler,
  type ExecutionContext,
  type NestInterceptor,
} from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import {
  isValidActivityBlock,
  isValidApprovalBlock,
  isValidEventActor,
  RequestContext,
  type ActivityBlock,
  type ApprovalBlock,
} from '@lib-infrastructure/core';
import {
  UnitOfWork,
  getDatabaseConnectionToken,
  getUnitOfWorkToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import { NonRetryableError } from '@lib-infrastructure/rabbitmq';
import { defer, lastValueFrom, type Observable } from 'rxjs';
import {
  getConsumedEventMetadata,
  isConsumedAnyEvent,
  type ConsumedEventMetadata,
} from './consumed-event-metadata';
import {
  INBOX_COLLECTION,
  type ConsumedEnvelope,
  type InboxRecord,
  type ResolvedEventConsumeOptions,
} from './contracts';
import { getConsumedCommandMetadata, type ConsumedCommandMetadata } from './consumed-command';
import { COMMAND_PATTERN } from './outgoing-command';
import type { ConsumedCommandEnvelope } from './contracts';
import { cloneApprovalBlock, validateConsumedEventData } from './validate-data';

class DuplicateEventError extends Error {
  constructor() {
    super('Duplicate consumed event');
    this.name = 'DuplicateEventError';
  }
}

function isDuplicateKeyError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as { code?: unknown; codeName?: unknown };
  return candidate.code === 11000 || candidate.codeName === 'DuplicateKey';
}

function isTransientTransactionError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as {
    hasErrorLabel?: (label: string) => boolean;
    errorLabels?: unknown;
  };
  if (typeof candidate.hasErrorLabel === 'function') {
    try {
      if (candidate.hasErrorLabel('TransientTransactionError')) return true;
    } catch {
      // Ignore faulty error implementations and fall back to errorLabels array.
    }
  }
  return (
    Array.isArray(candidate.errorLabels) &&
    candidate.errorLabels.includes('TransientTransactionError')
  );
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

/**
 * Runtime service provided by `EventConsumeModule.forRoot()` that executes the
 * transactional event-consume pipeline for `@ConsumedEvent` handlers.
 */
@Injectable()
export class EventConsumeRuntime {
  private indexesEnsured = false;

  constructor(
    readonly consumer: string,
    readonly options: ResolvedEventConsumeOptions,
    private readonly moduleRef: ModuleRef,
  ) {}

  async ensureIndexes(directConnection?: DatabaseConnection): Promise<void> {
    if (this.indexesEnsured) return;
    const connection = directConnection ?? this.resolveConnection();
    const collection = connection?.db?.collection<InboxRecord>(INBOX_COLLECTION);
    if (!collection) return;
    await collection.createIndex(
      { processedAt: 1 },
      {
        expireAfterSeconds: this.options.inboxTtlSeconds,
        name: 'event_inbox_processed_ttl',
      },
    );
    this.indexesEnsured = true;
  }

  /**
   * Enforces that both `UnitOfWork` and the configured MongoDB `DatabaseConnection`
   * are resolvable and that the `event_inbox` TTL index exists before startup completes.
   */
  async assertReady(): Promise<void> {
    this.resolveUnitOfWork();
    const collection = this.resolveInboxCollection();
    if (this.indexesEnsured) return;
    await collection.createIndex(
      { processedAt: 1 },
      {
        expireAfterSeconds: this.options.inboxTtlSeconds,
        name: 'event_inbox_processed_ttl',
      },
    );
    this.indexesEnsured = true;
  }

  async execute(
    ctx: ExecutionContext,
    meta: ConsumedEventMetadata | ConsumedCommandMetadata,
    next: CallHandler,
  ): Promise<unknown> {
    return this.executeInternal(ctx, meta, next);
  }

  async executeAny(
    ctx: ExecutionContext,
    next: CallHandler,
  ): Promise<unknown> {
    return this.executeInternal(ctx, undefined, next);
  }

  private async executeInternal(
    ctx: ExecutionContext,
    meta: ConsumedEventMetadata | ConsumedCommandMetadata | undefined,
    next: CallHandler,
  ): Promise<unknown> {
    const raw = ctx.switchToRpc().getData<unknown>();
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
      throw new NonRetryableError('invalid-data');
    }

    const envelope = raw as Record<string, unknown>;
    const commandMeta = meta && 'command' in meta ? meta : undefined;

    // 1. Version check before payload validation or DB work.
    if (meta) {
      if (envelope.version !== meta.version) {
        throw new NonRetryableError('unsupported-version');
      }
    } else if (
      typeof envelope.version !== 'number' ||
      !Number.isSafeInteger(envelope.version) ||
      envelope.version < 1
    ) {
      throw new NonRetryableError('invalid-data');
    }

    if (
      !isNonEmptyString(envelope.id) ||
      (commandMeta
        ? (envelope.pattern !== commandMeta.pattern || typeof envelope.pattern !== 'string' || !COMMAND_PATTERN.test(envelope.pattern) || envelope.target !== this.consumer)
        : (!isNonEmptyString(envelope.type) || !isNonEmptyString(envelope.action))) ||
      typeof envelope.source !== 'string' ||
      typeof envelope.occurredAt !== 'string' ||
      !isNonEmptyString(envelope.correlationId) ||
      (envelope.causationId !== undefined &&
        typeof envelope.causationId !== 'string') ||
      !isValidEventActor(envelope.actor) ||
      (envelope.activity !== undefined &&
        !isValidActivityBlock(envelope.activity))
    ) {
      throw new NonRetryableError('invalid-data');
    }

    // 2. Validate consumer-owned data class for @ConsumedEvent, or require plain record for @ConsumedAnyEvent.
    let consumedData: unknown;
    if (meta) {
      consumedData = validateConsumedEventData(meta.data, envelope.data);
    } else {
      if (
        !envelope.data ||
        typeof envelope.data !== 'object' ||
        Array.isArray(envelope.data)
      ) {
        throw new NonRetryableError('invalid-data');
      }
      consumedData = envelope.data as Record<string, unknown>;
    }

    const actor = { type: envelope.actor.type, id: envelope.actor.id };
    const activity: ActivityBlock | undefined =
      envelope.activity !== undefined
        ? {
            target: {
              type: envelope.activity.target.type,
              id: envelope.activity.target.id,
              label: envelope.activity.target.label,
            },
            ...(envelope.activity.scope !== undefined
              ? {
                  scope: {
                    projectId: envelope.activity.scope.projectId,
                    label: envelope.activity.scope.label,
                  },
                }
              : {}),
          }
        : undefined;
    const approval: ApprovalBlock | undefined =
      envelope.approval !== undefined
        ? isValidApprovalBlock(envelope.approval)
          ? cloneApprovalBlock(envelope.approval)
          : (envelope.approval as ApprovalBlock)
        : undefined;

    const consumedEnvelope: ConsumedEnvelope | ConsumedCommandEnvelope = {
      id: envelope.id,
      ...(commandMeta
        ? { pattern: commandMeta.pattern, target: this.consumer }
        : { type: envelope.type as string, action: envelope.action as string }),
      version: envelope.version as number,
      source: envelope.source,
      occurredAt: envelope.occurredAt,
      correlationId: envelope.correlationId,
      ...(envelope.causationId !== undefined
        ? { causationId: envelope.causationId }
        : {}),
      actor,
      ...(activity !== undefined ? { activity } : {}),
      ...(approval !== undefined ? { approval } : {}),
      data: consumedData,
    };

    const args = ctx.getArgs();
    args[0] = consumedEnvelope;

    const uow = this.resolveUnitOfWork();
    const inboxCollection = this.resolveInboxCollection();
    const routingKey = commandMeta ? commandMeta.pattern : `${envelope.type}.${envelope.action}`;

    // 3. Propagate RequestContext (correlationId -> requestId, event.id -> causationId, actor -> actor).
    return RequestContext.run(
      {
        requestId: consumedEnvelope.correlationId,
        causationId: consumedEnvelope.id,
        actor: consumedEnvelope.actor,
      },
      async () => {
        try {
          // 4. Atomic inbox insert + handler execution inside UnitOfWork transaction.
          return await uow.run(async () => {
            const session = uow.currentSession();
            const record: InboxRecord = {
              _id: `${this.consumer}:${consumedEnvelope.id}`,
              consumer: this.consumer,
              eventId: consumedEnvelope.id,
              routingKey,
              version: consumedEnvelope.version,
              source: consumedEnvelope.source,
              processedAt: new Date(),
            };

            try {
              await inboxCollection.insertOne(record, { session });
            } catch (error) {
              if (
                isDuplicateKeyError(error) &&
                !isTransientTransactionError(error)
              ) {
                throw new DuplicateEventError();
              }
              throw error;
            }

            return lastValueFrom(next.handle(), { defaultValue: undefined });
          });
        } catch (error) {
          if (error instanceof DuplicateEventError) {
            return undefined;
          }
          throw error;
        }
      },
    );
  }

  private resolveUnitOfWork(): UnitOfWork {
    let uow: UnitOfWork | undefined;
    try {
      uow = this.moduleRef.get<UnitOfWork>(
        getUnitOfWorkToken(this.options.connectionName),
        { strict: false },
      );
    } catch {
      uow = undefined;
    }
    if (!uow) {
      throw new Error(
        'UnitOfWork is not available. Import DatabaseModule alongside EventConsumeModule.',
      );
    }
    return uow;
  }

  private resolveConnection(): DatabaseConnection | undefined {
    try {
      return this.moduleRef.get<DatabaseConnection>(
        getDatabaseConnectionToken(this.options.connectionName),
        { strict: false },
      );
    } catch {
      return undefined;
    }
  }

  private resolveInboxCollection() {
    const connection = this.resolveConnection();
    const db = connection?.db;
    if (!db) {
      throw new Error(
        'Database connection is not available for event_inbox insertion',
      );
    }
    return db.collection<InboxRecord>(INBOX_COLLECTION);
  }
}

/**
 * Method-scoped Nest microservice interceptor attached by `@ConsumedEvent`.
 * Depends on `EventConsumeRuntime` (provided by `EventConsumeModule.forRoot()`),
 * ensuring boot fails fast if `@ConsumedEvent` is used without importing `EventConsumeModule`.
 */
@Injectable()
export class EventConsumeInterceptor implements NestInterceptor {
  constructor(private readonly runtime: EventConsumeRuntime) {}

  intercept(ctx: ExecutionContext, next: CallHandler): Observable<unknown> {
    if (ctx.getType() !== 'rpc') return next.handle();
    const handler = ctx.getHandler();
    const meta = getConsumedCommandMetadata(handler) ?? getConsumedEventMetadata(handler);
    if (meta) {
      return defer(() => this.runtime.execute(ctx, meta, next));
    }
    if (isConsumedAnyEvent(handler)) {
      return defer(() => this.runtime.executeAny(ctx, next));
    }
    return next.handle();
  }
}

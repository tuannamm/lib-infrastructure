import { AsyncLocalStorage } from 'node:async_hooks';
import { Inject, Injectable, Optional } from '@nestjs/common';
import { getConnectionToken } from '@nestjs/mongoose';
import type { ClientSession, Connection } from 'mongoose';

export const DEFAULT_MAX_TRANSACTION_ATTEMPTS = 5;
export const DEFAULT_TRANSACTION_RETRY_DELAY_MS = 10;

const TRANSIENT_TRANSACTION_ERROR = Symbol('TransientTransactionError');

export interface UnitOfWorkOptions {
  /** Maximum number of attempts for transient transaction or commit retries. */
  maxAttempts?: number;
  /** Base delay in milliseconds between retry attempts. */
  retryDelayMs?: number;
}

type TransactionPhase =
  | 'active'
  | 'flushing'
  | 'committing'
  | 'completed'
  | 'rolled_back';

interface TransactionState {
  session: ClientSession;
  phase: TransactionPhase;
  beforeCommitCallbacks: Array<() => void | Promise<void>>;
  afterCommitCallbacks: Array<() => void | Promise<void>>;
}

function isActiveTransactionState(
  state: TransactionState | undefined,
): state is TransactionState {
  return (
    state !== undefined &&
    (state.phase === 'active' || state.phase === 'flushing')
  );
}

const transactionStorage = new AsyncLocalStorage<
  Map<Connection, TransactionState>
>();

export function getUnitOfWorkToken(
  connectionName?: string,
): typeof UnitOfWork | string {
  return connectionName ? `DatabaseUnitOfWork:${connectionName}` : UnitOfWork;
}

export function getActiveTransactionSession(
  connection?: Connection,
): ClientSession | undefined {
  if (!connection) return undefined;
  const state = transactionStorage.getStore()?.get(connection);
  return isActiveTransactionState(state) ? state.session : undefined;
}

export function hasMongoErrorLabel(error: unknown, label: string): boolean {
  if (!error || typeof error !== 'object') return false;
  const candidate = error as {
    hasErrorLabel?: (name: string) => boolean;
    errorLabels?: unknown;
  };
  if (typeof candidate.hasErrorLabel === 'function') {
    try {
      if (candidate.hasErrorLabel(label)) return true;
    } catch {
      // Ignore faulty implementations and fall back to errorLabels array check.
    }
  }
  return (
    Array.isArray(candidate.errorLabels) &&
    candidate.errorLabels.includes(label)
  );
}

export function markTransientTransactionError(error: Error): void {
  Object.defineProperty(error, TRANSIENT_TRANSACTION_ERROR, {
    value: true,
    enumerable: false,
    configurable: false,
  });
}

export function isTransientTransactionError(error: unknown): boolean {
  if (!error || typeof error !== 'object') return false;
  if ((error as Record<symbol, unknown>)[TRANSIENT_TRANSACTION_ERROR] === true)
    return true;
  return hasMongoErrorLabel(error, 'TransientTransactionError');
}

function isUnknownCommitResultError(error: unknown): boolean {
  return hasMongoErrorLabel(error, 'UnknownTransactionCommitResult');
}

async function delayRetry(baseMs: number, attempt: number): Promise<void> {
  if (baseMs <= 0) return;
  const jitter = Math.floor(Math.random() * Math.max(1, baseMs));
  await new Promise((resolve) =>
    setTimeout(resolve, baseMs * attempt + jitter),
  );
}

@Injectable()
export class UnitOfWork {
  private readonly maxAttempts: number;
  private readonly retryDelayMs: number;

  constructor(
    @Inject(getConnectionToken())
    private readonly connection: Connection,
    @Optional() options: UnitOfWorkOptions = {},
  ) {
    const maxAttempts = options.maxAttempts ?? DEFAULT_MAX_TRANSACTION_ATTEMPTS;
    const retryDelayMs =
      options.retryDelayMs ?? DEFAULT_TRANSACTION_RETRY_DELAY_MS;
    if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1) {
      throw new Error('Invalid UnitOfWork maxAttempts');
    }
    if (!Number.isSafeInteger(retryDelayMs) || retryDelayMs < 0) {
      throw new Error('Invalid UnitOfWork retryDelayMs');
    }
    this.maxAttempts = maxAttempts;
    this.retryDelayMs = retryDelayMs;
  }

  inTransaction(): boolean {
    return isActiveTransactionState(
      transactionStorage.getStore()?.get(this.connection),
    );
  }

  currentSession(): ClientSession | undefined {
    const state = transactionStorage.getStore()?.get(this.connection);
    return isActiveTransactionState(state) ? state.session : undefined;
  }

  beforeCommit(cb: () => void | Promise<void>): void {
    const state = transactionStorage.getStore()?.get(this.connection);
    if (!isActiveTransactionState(state)) {
      throw new Error('beforeCommit requires an active transaction');
    }
    state.beforeCommitCallbacks.push(cb);
  }

  afterCommit(cb: () => void | Promise<void>): void {
    const state = transactionStorage.getStore()?.get(this.connection);
    if (!isActiveTransactionState(state)) {
      throw new Error('afterCommit requires an active transaction');
    }
    state.afterCommitCallbacks.push(cb);
  }

  async run<T>(fn: () => Promise<T>): Promise<T> {
    // Nested run() joins the active outer transaction on the same connection.
    if (this.inTransaction()) {
      return await fn();
    }

    const session = await this.connection.startSession();
    let result!: T;
    let callbacks: Array<() => void | Promise<void>> = [];

    try {
      for (let attempt = 1; ; attempt++) {
        const state: TransactionState = {
          session,
          phase: 'active',
          beforeCommitCallbacks: [],
          afterCommitCallbacks: [],
        };
        const parentMap = transactionStorage.getStore();
        const nextMap = new Map(parentMap ?? []);
        nextMap.set(this.connection, state);

        session.startTransaction();
        try {
          result = await transactionStorage.run(nextMap, async () => {
            const value = await fn();
            // Flush enlisted pre-commit work (e.g. outbox rows) inside the active
            // transaction in registration order before committing.
            state.phase = 'flushing';
            for (let i = 0; i < state.beforeCommitCallbacks.length; i++) {
              await state.beforeCommitCallbacks[i]();
            }
            // Transition synchronously before returning so no microtask between
            // beforeCommit drain and commitTransaction() can observe an active unit.
            state.phase = 'committing';
            return value;
          });
          await this.commitWithRetry(session);
          state.phase = 'completed';
          callbacks = state.afterCommitCallbacks;
          break;
        } catch (error) {
          state.phase = 'rolled_back';
          if (session.inTransaction()) {
            await session.abortTransaction().catch(() => undefined);
          }
          if (
            isTransientTransactionError(error) &&
            attempt < this.maxAttempts
          ) {
            await delayRetry(this.retryDelayMs, attempt);
            continue;
          }
          throw error;
        }
      }
    } finally {
      await session.endSession();
    }

    // Run afterCommit hooks only after commit succeeded and outside the transaction scope.
    for (const cb of callbacks) {
      await cb();
    }

    return result;
  }

  private async commitWithRetry(session: ClientSession): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        await session.commitTransaction();
        return;
      } catch (error) {
        if (isUnknownCommitResultError(error) && attempt < this.maxAttempts) {
          await delayRetry(this.retryDelayMs, attempt);
          continue;
        }
        throw error;
      }
    }
  }
}

import { AsyncLocalStorage } from 'node:async_hooks';
import { Types, type ClientSession } from 'mongoose';

export interface FakeOutboxLastError {
  name: string;
  code: string | number | null;
  category: string;
  attempt: number;
  at: string;
  fingerprint: string;
  message?: string;
}

export interface FakeOutboxDoc {
  _id: string;
  seq?: Types.ObjectId;
  source: string;
  kind?: 'event' | 'command';
  destination?: string;
  routingKey: string;
  envelope: Record<string, unknown>;
  status: 'pending' | 'published';
  attempts: number;
  nextAttemptAt: Date;
  lastError: FakeOutboxLastError | string | null;
  lockedBy: string | null;
  lockedUntil: Date | null;
  createdAt: Date;
  publishedAt: Date | null;
}

export class FakeUnitOfWork {
  private readonly als = new AsyncLocalStorage<{
    session: ClientSession;
    phase: 'active' | 'flushing' | 'committing' | 'completed' | 'rolled_back';
    beforeCommitCbs: Array<() => void | Promise<void>>;
    afterCommitCbs: Array<() => void | Promise<void>>;
  }>();
  private sessionSeq = 0;
  maxAttempts = 3;

  async run<T>(fn: () => Promise<T>): Promise<T> {
    if (this.inTransaction()) {
      return fn();
    }
    const session = { id: ++this.sessionSeq } as unknown as ClientSession;
    let result!: T;
    let afterCommitCbs: Array<() => void | Promise<void>> = [];
    for (let attempt = 1; ; attempt++) {
      const state = {
        session,
        phase: 'active' as 'active' | 'flushing' | 'committing' | 'completed' | 'rolled_back',
        beforeCommitCbs: [] as Array<() => void | Promise<void>>,
        afterCommitCbs: [] as Array<() => void | Promise<void>>,
      };
      try {
        result = await this.als.run(state, async () => {
          const value = await fn();
          state.phase = 'flushing';
          for (let i = 0; i < state.beforeCommitCbs.length; i++) {
            await state.beforeCommitCbs[i]();
          }
          state.phase = 'committing';
          return value;
        });
        state.phase = 'completed';
        afterCommitCbs = state.afterCommitCbs;
        break;
      } catch (error) {
        state.phase = 'rolled_back';
        const labels = (error as { errorLabels?: string[] })?.errorLabels;
        if (
          Array.isArray(labels) &&
          labels.includes('TransientTransactionError') &&
          attempt < this.maxAttempts
        ) {
          continue;
        }
        throw error;
      }
    }
    for (const cb of afterCommitCbs) {
      await cb();
    }
    return result;
  }

  inTransaction(): boolean {
    const state = this.als.getStore();
    return (
      state !== undefined &&
      (state.phase === 'active' || state.phase === 'flushing')
    );
  }

  currentSession(): ClientSession | undefined {
    return this.inTransaction() ? this.als.getStore()?.session : undefined;
  }

  beforeCommit(cb: () => void | Promise<void>): void {
    const store = this.als.getStore();
    if (!store || (store.phase !== 'active' && store.phase !== 'flushing')) {
      throw new Error('beforeCommit called outside active transaction');
    }
    store.beforeCommitCbs.push(cb);
  }

  afterCommit(cb: () => void | Promise<void>): void {
    const store = this.als.getStore();
    if (!store || (store.phase !== 'active' && store.phase !== 'flushing')) {
      throw new Error('afterCommit called outside active transaction');
    }
    store.afterCommitCbs.push(cb);
  }
}

function matchesFilter(doc: Record<string, any>, filter: Record<string, any>): boolean {
  for (const [key, cond] of Object.entries(filter)) {
    if (key === '$or') {
      if (!(cond as Record<string, any>[]).some((sub) => matchesFilter(doc, sub))) {
        return false;
      }
      continue;
    }
    const value = doc[key];
    if (cond && typeof cond === 'object' && !(cond instanceof Date) && !Array.isArray(cond)) {
      if ('$exists' in cond && (value !== undefined) !== cond.$exists) return false;
      if ('$lte' in cond) {
        if (value == null || value > cond.$lte) return false;
      }
      if ('$lt' in cond) {
        if (value == null || value >= cond.$lt) return false;
      }
      if ('$gt' in cond) {
        if (value == null || value <= cond.$gt) return false;
      }
      if ('$in' in cond) {
        if (!(cond.$in as unknown[]).includes(value)) return false;
      }
      if ('$ne' in cond) {
        if (value === cond.$ne) return false;
      }
    } else if (value !== cond && !(value === undefined && cond === null)) {
      return false;
    }
  }
  return true;
}

function sortableValue(val: unknown): number | string {
  if (val instanceof Date) return val.getTime();
  if (val instanceof Types.ObjectId) return val.toHexString();
  if (val == null) return '';
  return String(val);
}

function compareDocs(
  a: Record<string, any>,
  b: Record<string, any>,
  sort: Record<string, 1 | -1>,
): number {
  for (const [field, dir] of Object.entries(sort)) {
    const av = sortableValue(a[field]);
    const bv = sortableValue(b[field]);
    if (av < bv) return -1 * dir;
    if (av > bv) return 1 * dir;
  }
  return 0;
}

export class InMemoryOutboxCollection {
  readonly docs: FakeOutboxDoc[] = [];
  readonly insertedSessions: Array<ClientSession | undefined> = [];
  readonly createdIndexes: Array<{
    spec: Record<string, number>;
    options?: Record<string, unknown>;
  }> = [];

  async distinct(field: string, filter: Record<string, any>): Promise<unknown[]> {
    return [...new Set(this.docs.filter(doc => matchesFilter(doc, filter)).map(doc => (doc as any)[field]))];
  }

  async createIndex(
    spec: Record<string, number>,
    options?: Record<string, unknown>,
  ): Promise<string> {
    this.createdIndexes.push({ spec, options });
    return String(options?.name ?? Object.keys(spec).join('_'));
  }

  async insertOne(
    doc: FakeOutboxDoc,
    options?: { session?: ClientSession },
  ): Promise<{ insertedId: string }> {
    if (this.docs.some((d) => d._id === doc._id)) {
      throw new Error(`E11000 duplicate key error: ${doc._id}`);
    }
    this.insertedSessions.push(options?.session);
    this.docs.push({ ...doc });
    return { insertedId: doc._id };
  }

  readonly insertManySizes: number[] = [];

  async insertMany(
    docs: FakeOutboxDoc[],
    options?: { session?: ClientSession },
  ): Promise<{ insertedCount: number }> {
    this.insertManySizes.push(docs.length);
    for (const doc of docs) await this.insertOne(doc, options);
    return { insertedCount: docs.length };
  }

  async findOne(
    filter: Record<string, any>,
    options?: { sort?: Record<string, 1 | -1> },
  ): Promise<FakeOutboxDoc | null> {
    const matched = this.docs.filter((d) => matchesFilter(d, filter));
    if (options?.sort) {
      matched.sort((a, b) => compareDocs(a, b, options.sort!));
    }
    return matched[0] ? { ...matched[0] } : null;
  }

  find(filter: Record<string, any>) {
    let sortSpec: Record<string, 1 | -1> | undefined;
    let limitCount: number | undefined;
    const docs = this.docs;
    const cursor = {
      sort(spec: Record<string, 1 | -1>) {
        sortSpec = spec;
        return cursor;
      },
      limit(n: number) {
        limitCount = n;
        return cursor;
      },
      async toArray(): Promise<FakeOutboxDoc[]> {
        let matched = docs.filter((d) => matchesFilter(d, filter));
        if (sortSpec) {
          matched = [...matched].sort((a, b) => compareDocs(a, b, sortSpec!));
        }
        if (limitCount !== undefined) {
          matched = matched.slice(0, limitCount);
        }
        return matched.map((d) => ({ ...d }));
      },
    };
    return cursor;
  }

  async findOneAndUpdate(
    filter: Record<string, any>,
    update: { $set?: Partial<FakeOutboxDoc> },
    _options?: Record<string, unknown>,
  ): Promise<FakeOutboxDoc | null> {
    const idx = this.docs.findIndex((d) => matchesFilter(d, filter));
    if (idx === -1) return null;
    if (update.$set) {
      this.docs[idx] = { ...this.docs[idx], ...update.$set };
    }
    return { ...this.docs[idx] };
  }

  async updateOne(
    filter: Record<string, any>,
    update: { $set?: Partial<FakeOutboxDoc> },
  ): Promise<{ matchedCount: number; modifiedCount: number }> {
    const idx = this.docs.findIndex((d) => matchesFilter(d, filter));
    if (idx === -1) return { matchedCount: 0, modifiedCount: 0 };
    if (update.$set) {
      this.docs[idx] = { ...this.docs[idx], ...update.$set };
    }
    return { matchedCount: 1, modifiedCount: 1 };
  }

  async updateMany(
    filter: Record<string, any>,
    update: { $set?: Partial<FakeOutboxDoc> },
  ): Promise<{ matchedCount: number; modifiedCount: number }> {
    let count = 0;
    for (let i = 0; i < this.docs.length; i++) {
      if (matchesFilter(this.docs[i], filter)) {
        if (update.$set) {
          this.docs[i] = { ...this.docs[i], ...update.$set };
        }
        count++;
      }
    }
    return { matchedCount: count, modifiedCount: count };
  }
}

export function createFakeConnection(collection: InMemoryOutboxCollection) {
  return {
    db: {
      collection: (name: string) => {
        if (name !== 'event_outbox') {
          throw new Error(`Unexpected collection requested: ${name}`);
        }
        return collection;
      },
    },
  };
}

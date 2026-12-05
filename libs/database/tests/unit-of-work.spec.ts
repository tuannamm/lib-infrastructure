require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const {
  DatabaseModule,
  DatabaseError,
  Entity,
  Field,
  MongoDBRepository,
  UnitOfWork,
} = require('../src');
const { resolveDatabaseOptions } = require('../src/lib/options');

function makeErrorWithLabel(label, message = label) {
  const err = new Error(message);
  err.errorLabels = [label];
  err.hasErrorLabel = (name) => err.errorLabels.includes(name);
  return err;
}

function createFakeConnection(behavior = {}) {
  const events = [];
  let sessionCount = 0;

  const connection = {
    events,
    get sessionCount() {
      return sessionCount;
    },
    async startSession() {
      sessionCount++;
      let active = false;
      const id = sessionCount;
      const session = {
        id,
        inTransaction: () => active,
        startTransaction() {
          active = true;
          events.push(`start:${id}`);
        },
        async commitTransaction() {
          events.push(`commit:${id}`);
          if (behavior.onCommit) await behavior.onCommit(session);
          active = false;
        },
        async abortTransaction() {
          events.push(`abort:${id}`);
          active = false;
        },
        async endSession() {
          events.push(`end:${id}`);
          active = false;
        },
      };
      return session;
    },
  };
  return connection;
}

test('UnitOfWork outside transaction reports inactive state and rejects afterCommit', () => {
  const connection = createFakeConnection();
  const uow = new UnitOfWork(connection);
  assert.equal(uow.inTransaction(), false);
  assert.equal(uow.currentSession(), undefined);
  assert.throws(() => uow.afterCommit(() => {}), /active transaction/i);
});

test('UnitOfWork.run commits, exposes currentSession, and runs afterCommit callbacks in FIFO order after commit', async () => {
  const connection = createFakeConnection();
  const uow = new UnitOfWork(connection);
  const order = [];

  const result = await uow.run(async () => {
    assert.equal(uow.inTransaction(), true);
    assert.ok(uow.currentSession());
    order.push('work');
    uow.afterCommit(async () => {
      assert.equal(uow.inTransaction(), false);
      assert.equal(uow.currentSession(), undefined);
      await new Promise((r) => setTimeout(r, 5));
      order.push('after-1');
    });
    uow.afterCommit(() => {
      order.push('after-2');
    });
    return 'committed';
  });

  assert.equal(result, 'committed');
  assert.equal(uow.inTransaction(), false);
  assert.equal(uow.currentSession(), undefined);
  assert.deepEqual(order, ['work', 'after-1', 'after-2']);
  assert.deepEqual(connection.events, ['start:1', 'commit:1', 'end:1']);
});

test('UnitOfWork.run rolls back on error and skips afterCommit callbacks', async () => {
  const connection = createFakeConnection();
  const uow = new UnitOfWork(connection);
  let afterCalled = false;

  await assert.rejects(
    uow.run(async () => {
      uow.afterCommit(() => {
        afterCalled = true;
      });
      throw new Error('domain failure');
    }),
    /domain failure/,
  );

  assert.equal(afterCalled, false);
  assert.equal(uow.inTransaction(), false);
  assert.equal(uow.currentSession(), undefined);
  assert.deepEqual(connection.events, ['start:1', 'abort:1', 'end:1']);
});

test('nested UnitOfWork.run joins the outer transaction and defers afterCommit until outer commits', async () => {
  const connection = createFakeConnection();
  const uow = new UnitOfWork(connection);
  const order = [];

  const result = await uow.run(async () => {
    const outerSession = uow.currentSession();
    uow.afterCommit(() => order.push('outer-after'));

    const nested = await uow.run(async () => {
      assert.equal(uow.currentSession(), outerSession);
      assert.equal(connection.sessionCount, 1);
      uow.afterCommit(() => order.push('inner-after'));
      order.push('inner-work');
      return 'nested-ok';
    });

    // Inner afterCommit must not have executed yet.
    assert.deepEqual(order, ['inner-work']);
    order.push('outer-work');
    return nested;
  });

  assert.equal(result, 'nested-ok');
  assert.equal(connection.sessionCount, 1);
  assert.deepEqual(order, [
    'inner-work',
    'outer-work',
    'outer-after',
    'inner-after',
  ]);
  assert.deepEqual(connection.events, ['start:1', 'commit:1', 'end:1']);
});

test('UnitOfWork retries TransientTransactionError up to bounded attempts and clears stale afterCommit callbacks', async () => {
  const connection = createFakeConnection();
  const uow = new UnitOfWork(connection, { maxAttempts: 4, retryDelayMs: 1 });
  let attempts = 0;
  const afterRuns = [];

  const result = await uow.run(async () => {
    attempts++;
    const currentAttempt = attempts;
    uow.afterCommit(() => afterRuns.push(currentAttempt));
    if (attempts < 3) {
      throw makeErrorWithLabel('TransientTransactionError', 'WriteConflict');
    }
    return 'ok-on-3';
  });

  assert.equal(result, 'ok-on-3');
  assert.equal(attempts, 3);
  assert.deepEqual(afterRuns, [3]);

  // Exhausted retries fail after bounded attempts.
  let failAttempts = 0;
  await assert.rejects(
    uow.run(async () => {
      failAttempts++;
      throw makeErrorWithLabel('TransientTransactionError', 'always conflict');
    }),
    /always conflict/,
  );
  assert.equal(failAttempts, 4);
});

test('UnitOfWork retries commitTransaction on UnknownTransactionCommitResult without re-running fn', async () => {
  let commitCalls = 0;
  const connection = createFakeConnection({
    onCommit() {
      commitCalls++;
      if (commitCalls < 3) {
        throw makeErrorWithLabel('UnknownTransactionCommitResult');
      }
    },
  });
  const uow = new UnitOfWork(connection, { maxAttempts: 4, retryDelayMs: 1 });
  let fnCalls = 0;
  let afterCommitCalls = 0;

  const result = await uow.run(async () => {
    fnCalls++;
    uow.afterCommit(() => {
      afterCommitCalls++;
    });
    return 'done';
  });

  assert.equal(result, 'done');
  assert.equal(fnCalls, 1);
  assert.equal(commitCalls, 3);
  assert.equal(afterCommitCalls, 1);

  // Bounded commit retries: stops and skips afterCommit when commit never confirms.
  let persistentCommits = 0;
  const failingConnection = createFakeConnection({
    onCommit() {
      persistentCommits++;
      throw makeErrorWithLabel('UnknownTransactionCommitResult');
    },
  });
  const failingUow = new UnitOfWork(failingConnection, {
    maxAttempts: 3,
    retryDelayMs: 1,
  });
  let failingAfter = 0;
  await assert.rejects(
    failingUow.run(async () => {
      failingUow.afterCommit(() => {
        failingAfter++;
      });
    }),
    /UnknownTransactionCommitResult/,
  );
  assert.equal(persistentCommits, 3);
  assert.equal(failingAfter, 0);
});

test('MongoDBRepository automatically attaches currentSession for the matching connection and preserves TransientTransactionError', async () => {
  const connection = createFakeConnection();
  const otherConnection = createFakeConnection();
  const uow = new UnitOfWork(connection);
  const otherUow = new UnitOfWork(otherConnection);

  class Item {}
  Field({ type: String })(Item.prototype, 'name');
  Entity({ collection: 'items' })(Item);

  const recorded = [];
  const makeQuery = (op, returnValue) => {
    const q = {
      session(s) {
        recorded.push({ op, session: s });
        return q;
      },
      lean() {
        return q;
      },
      async exec() {
        if (!recorded.some((r) => r.op === op)) recorded.push({ op, session: undefined });
        return returnValue;
      },
    };
    return q;
  };

  let failOnceWithTransient = false;
  const fakeModel = {
    db: connection,
    async create(input, options) {
      recorded.push({ op: 'create', isArray: Array.isArray(input), session: options?.session });
      if (failOnceWithTransient) {
        failOnceWithTransient = false;
        throw makeErrorWithLabel(
          'TransientTransactionError',
          'mongodb://secret-cred@host WriteConflict',
        );
      }
      const doc = { _id: '1', name: 'a', toObject: () => ({ _id: '1', name: 'a' }) };
      return Array.isArray(input) ? [doc] : doc;
    },
    find() {
      return makeQuery('find', []);
    },
    findOne() {
      return makeQuery('findOne', null);
    },
    findById() {
      return makeQuery('findById', null);
    },
    findByIdAndUpdate(_id, _update, options) {
      recorded.push({ op: 'updateById', session: options?.session });
      return { lean: () => ({ exec: async () => null }) };
    },
    deleteOne() {
      return makeQuery('deleteById', { deletedCount: 1 });
    },
    countDocuments() {
      return makeQuery('count', 0);
    },
  };

  class ItemRepository extends MongoDBRepository {
    entity = Item;
  }
  const repo = new ItemRepository(fakeModel);

  await uow.run(async () => {
    const active = uow.currentSession();
    await repo.create({ name: 'a' });
    await repo.find({});
    await repo.findOne({});
    await repo.findById('1');
    await repo.updateById('1', { name: 'b' });
    await repo.deleteById('1');
    await repo.count({});

    assert.equal(recorded.length, 7);
    assert.equal(recorded[0].isArray, true);
    for (const entry of recorded) {
      assert.equal(entry.session, active, `Expected session for ${entry.op}`);
    }
  });

  // Transaction on a different connection must NOT attach its session to this repository.
  recorded.length = 0;
  await otherUow.run(async () => {
    await repo.findOne({});
    assert.equal(recorded[0].session, undefined);
  });

  // TransientTransactionError caught by MongoDBRepository still triggers UnitOfWork retry without leaking credentials.
  failOnceWithTransient = true;
  let repoAttempts = 0;
  await uow.run(async () => {
    repoAttempts++;
    await repo.create({ name: 'retry' });
  });
  assert.equal(repoAttempts, 2);

  // If retries are exhausted, sanitized DatabaseError is thrown with no raw driver details.
  const failingUow = new UnitOfWork(connection, { maxAttempts: 1, retryDelayMs: 1 });
  failOnceWithTransient = true;
  await assert.rejects(
    failingUow.run(() => repo.create({ name: 'fail' })),
    (error) =>
      error instanceof DatabaseError &&
      !error.message.includes('secret-cred'),
  );
});

test('DatabaseModule exports UnitOfWork and resolveDatabaseOptions accepts replicaSet and directConnection', () => {
  const rootModule = DatabaseModule.forRoot({
    uri: 'mongodb://admin:admin123@localhost:27017/project-management?authSource=admin&replicaSet=rs0&directConnection=true',
  });
  assert.ok(rootModule.exports.includes(UnitOfWork));

  const resolved = resolveDatabaseOptions({
    uri: 'mongodb://localhost:27017/db',
    replicaSet: 'rs0',
    directConnection: true,
  });
  assert.equal(resolved.replicaSet, 'rs0');
  assert.equal(resolved.directConnection, true);

  assert.throws(
    () =>
      resolveDatabaseOptions({
        uri: 'mongodb://localhost:27017/db',
        directConnection: 'true',
      }),
    /directConnection/,
  );
});

test('beforeCommit runs inside the active transaction in registration order before commit, joins nested run, aborts on error, and resets on retry', async () => {
  const events: string[] = [];
  let failBeforeCommitOnce = false;
  const session = {
    active: false,
    inTransaction() {
      return this.active;
    },
    startTransaction() {
      this.active = true;
      events.push('start');
    },
    async commitTransaction() {
      this.active = false;
      events.push('commit');
    },
    async abortTransaction() {
      this.active = false;
      events.push('abort');
    },
    async endSession() {
      events.push('end');
    },
  };
  const connection = {
    async startSession() {
      return session;
    },
  } as any;
  const uow = new UnitOfWork(connection, { maxAttempts: 3, retryDelayMs: 0 });

  // Outside transaction must throw synchronously
  assert.throws(() => uow.beforeCommit(() => undefined), /beforeCommit/);

  // Registration order + nested run + active session inside beforeCommit + afterCommit after commit
  await uow.run(async () => {
    uow.beforeCommit(async () => {
      assert.equal(uow.inTransaction(), true);
      assert.equal(uow.currentSession(), session);
      events.push('before-1');
    });
    await uow.run(async () => {
      uow.beforeCommit(() => {
        assert.equal(uow.inTransaction(), true);
        events.push('before-nested');
      });
      uow.afterCommit(() => {
        events.push('after-nested');
      });
    });
    uow.beforeCommit(() => {
      events.push('before-2');
    });
    uow.afterCommit(() => {
      events.push('after-outer');
    });
    events.push('body');
  });
  assert.deepEqual(events, [
    'start',
    'body',
    'before-1',
    'before-nested',
    'before-2',
    'commit',
    'end',
    'after-nested',
    'after-outer',
  ]);

  // Failure in beforeCommit aborts transaction and skips afterCommit
  events.length = 0;
  let afterRan = false;
  await assert.rejects(
    uow.run(async () => {
      uow.beforeCommit(() => {
        throw new Error('flush failed');
      });
      uow.afterCommit(() => {
        afterRan = true;
      });
    }),
    /flush failed/,
  );
  assert.equal(afterRan, false);
  assert.deepEqual(events, ['start', 'abort', 'end']);

  // Transient error in beforeCommit retries with a fresh callback list (runs once on succeeding attempt)
  events.length = 0;
  failBeforeCommitOnce = true;
  let flushedCount = 0;
  await uow.run(async () => {
    uow.beforeCommit(() => {
      if (failBeforeCommitOnce) {
        failBeforeCommitOnce = false;
        const err = Object.assign(new Error('transient flush'), {
          errorLabels: ['TransientTransactionError'],
        });
        throw err;
      }
      flushedCount++;
    });
  });
  assert.equal(flushedCount, 1);
  assert.deepEqual(events, ['start', 'abort', 'start', 'commit', 'end']);
});

test('UnitOfWork state transitions prevent inherited ALS callbacks from seeing an active transaction after commit or rollback', async () => {
  let inTxDuringCommit: boolean | undefined;
  let commitError: unknown;
  const session = {
    active: false,
    inTransaction() {
      return this.active;
    },
    startTransaction() {
      this.active = true;
    },
    async commitTransaction() {
      inTxDuringCommit = uow.inTransaction();
      try {
        uow.beforeCommit(() => undefined);
      } catch (e) {
        commitError = e;
      }
      this.active = false;
    },
    async abortTransaction() {
      this.active = false;
    },
    async endSession() {
      return undefined;
    },
  };
  const connection = {
    async startSession() {
      return session;
    },
  } as any;
  const uow = new UnitOfWork(connection, { maxAttempts: 1, retryDelayMs: 0 });

  // 1. Timer & unawaited promise scheduled inside committed uow.run
  let timerProbe!: Promise<void>;
  let promiseProbe!: Promise<void>;
  let afterCommitInTx: boolean | undefined;

  await uow.run(async () => {
    timerProbe = new Promise<void>((resolve) => {
      setTimeout(() => {
        assert.equal(uow.inTransaction(), false);
        assert.equal(uow.currentSession(), undefined);
        assert.throws(() => uow.beforeCommit(() => undefined), /beforeCommit/);
        assert.throws(() => uow.afterCommit(() => undefined), /afterCommit/);
        resolve();
      }, 15);
    });
    promiseProbe = Promise.resolve()
      .then(() => new Promise((r) => setTimeout(r, 15)))
      .then(() => {
        assert.equal(uow.inTransaction(), false);
        assert.equal(uow.currentSession(), undefined);
        assert.throws(() => uow.beforeCommit(() => undefined), /beforeCommit/);
      });
    uow.afterCommit(() => {
      afterCommitInTx = uow.inTransaction();
      assert.throws(() => uow.beforeCommit(() => undefined), /beforeCommit/);
    });
  });

  assert.equal(inTxDuringCommit, false);
  assert.ok(commitError instanceof Error);
  assert.equal(afterCommitInTx, false);
  await Promise.all([timerProbe, promiseProbe]);

  // 2. Timer scheduled inside rolled-back uow.run
  let rollbackTimerProbe!: Promise<void>;
  await assert.rejects(
    uow.run(async () => {
      rollbackTimerProbe = new Promise<void>((resolve) => {
        setTimeout(() => {
          assert.equal(uow.inTransaction(), false);
          assert.equal(uow.currentSession(), undefined);
          assert.throws(() => uow.beforeCommit(() => undefined), /beforeCommit/);
          resolve();
        }, 15);
      });
      throw new Error('force-abort');
    }),
    /force-abort/,
  );
  await rollbackTimerProbe;
});

test('G1: microtask scheduled between beforeCommit drain and commitTransaction observes non-active transaction', async () => {
  const session = {
    active: false,
    inTransaction() {
      return this.active;
    },
    startTransaction() {
      this.active = true;
    },
    async commitTransaction() {
      this.active = false;
    },
    async abortTransaction() {
      this.active = false;
    },
    async endSession() {
      return undefined;
    },
  };
  const uow = new UnitOfWork(
    { startSession: async () => session } as any,
    { maxAttempts: 1, retryDelayMs: 0 },
  );

  // Queue a microtask via two chained Promise.resolve() ticks inside a beforeCommit
  // hook so it lands in the exact microtask window after the beforeCommit loop drains
  // and before await transactionStorage.run(...) resumes for commitTransaction().
  let microtaskInTx: boolean | undefined;
  let microtaskBeforeCommitErr: unknown;
  let microtaskDone!: Promise<void>;

  await uow.run(async () => {
    uow.beforeCommit(() => {
      microtaskDone = Promise.resolve()
        .then(() => undefined)
        .then(() => {
          microtaskInTx = uow.inTransaction();
          try {
            uow.beforeCommit(() => undefined);
          } catch (e) {
            microtaskBeforeCommitErr = e;
          }
        });
    });
  });

  await microtaskDone;
  assert.equal(microtaskInTx, false);
  assert.ok(microtaskBeforeCommitErr instanceof Error);
});

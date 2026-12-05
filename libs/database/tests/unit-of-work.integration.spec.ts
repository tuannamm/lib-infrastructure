require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { Module } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { getConnectionToken } = require('@nestjs/mongoose');
const {
  DatabaseModule,
  Entity,
  Field,
  MongoDBRepository,
  UnitOfWork,
} = require('../src');

const uri =
  process.env.DATABASE_TEST_MONGO_URI ??
  'mongodb://admin:admin123@127.0.0.1:27017/?authSource=admin&replicaSet=rs0&directConnection=true';

class AccountEntity {}
Field({ type: String, required: true, unique: true })(
  AccountEntity.prototype,
  'code',
);
Field({ type: Number, required: true })(AccountEntity.prototype, 'balance');
Entity({ collection: 'uow_accounts', autoIndex: true })(AccountEntity);

class LedgerEntity {}
Field({ type: String, required: true })(LedgerEntity.prototype, 'code');
Field({ type: Number, required: true })(LedgerEntity.prototype, 'delta');
Entity({ collection: 'uow_ledger' })(LedgerEntity);

class AccountRepository extends MongoDBRepository {
  entity = AccountEntity;
}
class LedgerRepository extends MongoDBRepository {
  entity = LedgerEntity;
}

async function withTestApp(run) {
  const dbName = `uow_test_${randomUUID().replaceAll('-', '')}`;
  class App {}
  Module({
    imports: [
      DatabaseModule.forRoot({ uri, dbName }),
      DatabaseModule.forFeature([AccountRepository, LedgerRepository]),
    ],
  })(App);
  const app = await NestFactory.createApplicationContext(App, {
    logger: false,
    abortOnError: false,
  });
  const connection = app.get(getConnectionToken());
  const uow = app.get(UnitOfWork);
  const accounts = app.get(AccountRepository);
  const ledger = app.get(LedgerRepository);
  // Pre-create collections so concurrent first-write transactions don't race on catalog DDL.
  await connection.db.createCollection('uow_accounts').catch(() => undefined);
  await connection.db.createCollection('uow_ledger').catch(() => undefined);
  try {
    await run({ connection, uow, accounts, ledger });
  } finally {
    await connection.dropDatabase();
    await app.close();
  }
}

test('commit persists writes across repositories atomically and runs afterCommit only after commit', async () => {
  await withTestApp(async ({ uow, accounts, ledger }) => {
    const events = [];
    const created = await uow.run(async () => {
      assert.equal(uow.inTransaction(), true);
      assert.ok(uow.currentSession());

      const acc = await accounts.create({ code: 'A1', balance: 100 });
      await ledger.create({ code: 'A1', delta: 100 });

      // Visible inside the transaction via automatic session propagation:
      assert.equal((await accounts.findById(acc._id)).balance, 100);
      assert.equal(await ledger.count({ code: 'A1' }), 1);

      uow.afterCommit(async () => {
        events.push({
          inTx: uow.inTransaction(),
          session: uow.currentSession(),
          persisted: (await accounts.findOne({ code: 'A1' }))?.balance,
        });
      });

      assert.equal(events.length, 0);
      return acc;
    });

    assert.equal(uow.inTransaction(), false);
    assert.equal(uow.currentSession(), undefined);
    assert.equal(events.length, 1);
    assert.deepEqual(events[0], {
      inTx: false,
      session: undefined,
      persisted: 100,
    });
    assert.equal((await accounts.findById(created._id)).balance, 100);
    assert.equal(await ledger.count({ code: 'A1' }), 1);
  });
});

test('rollback discards writes from all repositories and does not invoke afterCommit', async () => {
  await withTestApp(async ({ uow, accounts, ledger }) => {
    let afterCommitCalled = false;

    await assert.rejects(
      uow.run(async () => {
        await accounts.create({ code: 'R1', balance: 50 });
        await ledger.create({ code: 'R1', delta: 50 });
        uow.afterCommit(() => {
          afterCommitCalled = true;
        });
        throw new Error('force rollback');
      }),
      /force rollback/,
    );

    assert.equal(afterCommitCalled, false);
    assert.equal(await accounts.count({ code: 'R1' }), 0);
    assert.equal(await ledger.count({ code: 'R1' }), 0);
  });
});

test('nested run() joins the outer transaction: commits together or rolls back together', async () => {
  await withTestApp(async ({ uow, accounts, ledger }) => {
    const trace = [];
    await uow.run(async () => {
      const outerSession = uow.currentSession();
      await accounts.create({ code: 'N1', balance: 10 });
      uow.afterCommit(() => trace.push('outer'));

      await uow.run(async () => {
        assert.equal(uow.currentSession(), outerSession);
        await ledger.create({ code: 'N1', delta: 10 });
        uow.afterCommit(() => trace.push('inner'));
      });

      // Neither callback runs until the outer transaction commits.
      assert.deepEqual(trace, []);
    });

    assert.deepEqual(trace, ['outer', 'inner']);
    assert.equal(await accounts.count({ code: 'N1' }), 1);
    assert.equal(await ledger.count({ code: 'N1' }), 1);

    // If outer fails after inner succeeded, BOTH writes roll back and NO afterCommit runs.
    let rollbackAfterCalled = false;
    await assert.rejects(
      uow.run(async () => {
        await accounts.create({ code: 'N2', balance: 20 });
        await uow.run(async () => {
          await ledger.create({ code: 'N2', delta: 20 });
          uow.afterCommit(() => {
            rollbackAfterCalled = true;
          });
        });
        throw new Error('outer aborted');
      }),
      /outer aborted/,
    );

    assert.equal(rollbackAfterCalled, false);
    assert.equal(await accounts.count({ code: 'N2' }), 0);
    assert.equal(await ledger.count({ code: 'N2' }), 0);
  });
});

test('concurrent transactions updating the same document retry WriteConflict and preserve every update', async () => {
  await withTestApp(async ({ uow, accounts, ledger }) => {
    const seed = await accounts.create({ code: 'CONC', balance: 0 });
    const increments = 5;
    let afterCommitCount = 0;

    await Promise.all(
      Array.from({ length: increments }, (_, index) =>
        uow.run(async () => {
          const current = await accounts.findById(seed._id);
          // Small overlap window encourages real MongoDB WriteConflict retries.
          await new Promise((resolve) => setTimeout(resolve, 10));
          await accounts.updateById(seed._id, { balance: current.balance + 1 });
          await ledger.create({ code: `CONC-${index}`, delta: 1 });
          uow.afterCommit(() => {
            afterCommitCount++;
          });
        }),
      ),
    );

    const finalAccount = await accounts.findById(seed._id);
    assert.equal(finalAccount.balance, increments);
    assert.equal(await ledger.count({}), increments);
    assert.equal(afterCommitCount, increments);
  });
});

test('beforeCommit flushes writes inside the real Mongo transaction and rolls back cleanly on failure', async () => {
  await withTestApp(async ({ uow, accounts, ledger }) => {
    const order: string[] = [];

    await uow.run(async () => {
      await accounts.create({ code: 'BC-OK', balance: 10 });
      uow.beforeCommit(async () => {
        order.push('beforeCommit-1');
        await ledger.create({ code: 'BC-OK', delta: 10 });
      });
      await uow.run(async () => {
        uow.beforeCommit(async () => {
          order.push('beforeCommit-nested');
          await ledger.create({ code: 'BC-NESTED', delta: 5 });
        });
      });
      uow.afterCommit(() => {
        order.push('afterCommit');
      });
      order.push('body-end');
    });

    assert.deepEqual(order, [
      'body-end',
      'beforeCommit-1',
      'beforeCommit-nested',
      'afterCommit',
    ]);
    assert.equal(await accounts.count({ code: 'BC-OK' }), 1);
    assert.equal(await ledger.count({ code: 'BC-OK' }), 1);
    assert.equal(await ledger.count({ code: 'BC-NESTED' }), 1);

    // Failure in beforeCommit rolls back both body writes and earlier beforeCommit writes
    let afterFired = false;
    await assert.rejects(
      uow.run(async () => {
        await accounts.create({ code: 'BC-FAIL', balance: 99 });
        uow.beforeCommit(async () => {
          await ledger.create({ code: 'BC-FAIL', delta: 99 });
        });
        uow.beforeCommit(async () => {
          throw new Error('beforeCommit boom');
        });
        uow.afterCommit(() => {
          afterFired = true;
        });
      }),
      /beforeCommit boom/,
    );

    assert.equal(afterFired, false);
    assert.equal(await accounts.count({ code: 'BC-FAIL' }), 0);
    assert.equal(await ledger.count({ code: 'BC-FAIL' }), 0);
  });
});

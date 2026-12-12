import 'reflect-metadata';
import { test } from '@jest/globals';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { getConnectionToken } from '@nestjs/mongoose';
import type { Connection } from 'mongoose';
import {
  DatabaseModule,
  DatabaseConflictError,
  Entity,
  Field,
  MongoDBRepository,
  UnitOfWork,
} from '../src';
import { createTestIndexes } from '@lib-infrastructure/jest-preset/test-infra';

const uri = process.env.DATABASE_TEST_MONGO_URI!;

const tenantCode = { keys: { tenant: 1, code: 1 }, options: { unique: true, name: 'tenant_code' } } as const;

@Entity()
class Entry {
  @Field({ type: String, required: true })
  _id!: string;

  @Field({ type: String, required: true })
  tenant!: string;

  @Field({ type: String, required: true })
  code!: string;
}

class EntryRepository extends MongoDBRepository<Entry> {
  readonly entity = Entry;
}

async function start(collection: string) {
  @Module({
    imports: [
      DatabaseModule.forRoot({ uri, dbName: `dd1_${randomUUID().replaceAll('-', '')}` }),
      DatabaseModule.forFeature([{ repository: EntryRepository, collection }]),
    ],
  })
  class App {}
  return NestFactory.createApplicationContext(App, { logger: false, abortOnError: false });
}

test('one decorated entity uses independent collections in simultaneous apps with string UUID CRUD and explicit indexes', async () => {
  const apps = [];
  try {
    apps.push(await start('runtime_entries_a'));
    apps.push(await start('runtime_entries_b'));
    const first = apps[0].get(EntryRepository);
    const second = apps[1].get(EntryRepository);
    for (const [index, app] of apps.entries()) {
      const connection = app.get<Connection>(getConnectionToken());
      const collection = `runtime_entries_${index === 0 ? 'a' : 'b'}`;
      await connection.createCollection(collection);
      assert.equal((await connection.collection(collection).indexes()).some(i => i.name === 'tenant_code'), false);
      await createTestIndexes(connection, [{ collection, ...tenantCode }]);
      const indexes = await connection.collection(collection).indexes();
      assert.deepEqual(indexes.find(i => i.name === 'tenant_code')?.key, { tenant: 1, code: 1 });
      assert.equal(indexes.find(i => i.name === 'tenant_code')?.unique, true);
    }
    const id = randomUUID();
    // This assignment also exercises MongoDBDocument<Entry>'s string _id contract.
    const createdId: string = (await first.create({ _id: id, tenant: 't', code: 'one' }))._id;
    assert.equal(createdId, id);
    assert.equal((await first.findById(id))?._id, id);
    assert.equal((await first.findOne({ _id: id }))?.code, 'one');
    assert.equal((await first.find())[0]._id, id);
    assert.equal(await second.count(), 0);
    await assert.rejects(first.create({ _id: randomUUID(), tenant: 't', code: 'one' }), DatabaseConflictError);
    assert.equal((await first.updateById(id, { code: 'two' }))?.code, 'two');
    await second.create({ _id: id, tenant: 't', code: 'one' });
    assert.equal(await first.deleteById(id), true);
    assert.equal(await first.findById(id), null);
    assert.equal(await second.count(), 1);
    assert.equal((await apps[0].get<Connection>(getConnectionToken()).db!.listCollections().toArray()).some(c => c.name === 'runtime_entries_b'), false);
  } finally {
    for (const app of apps) {
      await app.get<Connection>(getConnectionToken()).dropDatabase();
      await app.close();
    }
  }
}, 30000);

test('dynamic string repositories propagate sessions through every CRUD operation and roll back writes', async () => {
  const app = await start('transaction_entries');
  const connection = app.get<Connection>(getConnectionToken());
  const repository = app.get(EntryRepository);
  const uow = app.get(UnitOfWork);
  try {
    await connection.createCollection('transaction_entries');
    await createTestIndexes(connection, [{ collection: 'transaction_entries', ...tenantCode }]);
    const id = randomUUID();
    await uow.run(async () => {
      await repository.create({ _id: id, tenant: 't', code: 'committed' });
      assert.equal((await repository.findById(id))?.code, 'committed');
      assert.equal(await repository.count(), 1);
      // A read outside the session cannot see the uncommitted write.
      assert.equal(await connection.collection('transaction_entries').countDocuments(), 0);
    });
    await assert.rejects(uow.run(async () => {
      await repository.updateById(id, { code: 'rolled-back' });
      assert.equal((await repository.findOne({ _id: id }))?.code, 'rolled-back');
      assert.equal((await repository.find())[0].code, 'rolled-back');
      assert.equal(await repository.deleteById(id), true);
      assert.equal(await repository.count(), 0);
      throw new Error('rollback');
    }), /rollback/);
    assert.equal((await repository.findById(id))?.code, 'committed');
    const rolledBackId = randomUUID();
    await assert.rejects(uow.run(async () => {
      await repository.create({ _id: rolledBackId, tenant: 't', code: 'new' });
      throw new Error('rollback create');
    }), /rollback create/);
    assert.equal(await repository.findById(rolledBackId), null);
  } finally {
    await connection.dropDatabase();
    await app.close();
  }
}, 15000);

test('real connections reject conflicting entity and collection registrations across feature modules', async () => {
  const app = await start('conflict_entries');
  const connection = app.get<Connection>(getConnectionToken());
  try {
    @Entity()
    class OtherEntry {}
    class OtherRepository extends MongoDBRepository<OtherEntry> {
      readonly entity = OtherEntry;
    }
    const { Test } = await import('@nestjs/testing');
    @Module({
      providers: [{ provide: getConnectionToken(), useValue: connection }],
      exports: [getConnectionToken()],
    })
    class SharedConnection {}
    for (const [repository, collection, message] of [
      [OtherRepository, 'conflict_entries', /Conflicting entities/],
      [EntryRepository, 'different_entries', /Conflicting collections/],
    ] as const) {
      const module = await Test.createTestingModule({
        imports: [DatabaseModule.forFeature([{ repository, collection }], { imports: [SharedConnection] })],
      }).compile();
      try {
        await assert.rejects(module.init(), message);
      } finally {
        await module.close();
      }
    }
    // Idempotent registrations continue sharing the existing model.
    const duplicate = await Test.createTestingModule({
      imports: [DatabaseModule.forFeature([{ repository: EntryRepository, collection: 'conflict_entries' }], { imports: [SharedConnection] })],
    }).compile();
    try {
      await duplicate.init();
      assert.equal(await duplicate.get(EntryRepository).count(), 0);
    } finally {
      await duplicate.close();
    }
  } finally {
    await connection.dropDatabase();
    await app.close();
  }
}, 15000);

test('static collections support string ids and unique conflicts from test-created indexes', async () => {
  @Entity({ collection: 'static_strings' })
  class StaticEntry {
    @Field({ type: String })
    _id!: string;
    @Field({ type: String })
    code!: string;
  }
  class StaticRepository extends MongoDBRepository<StaticEntry> {
    readonly entity = StaticEntry;
  }
  @Module({ imports: [
    DatabaseModule.forRoot({ uri, dbName: `dd1_${randomUUID().replaceAll('-', '')}` }),
    DatabaseModule.forFeature([StaticRepository]),
  ] })
  class App {}
  const app = await NestFactory.createApplicationContext(App, { logger: false });
  const connection = app.get<Connection>(getConnectionToken());
  try {
    const repository = app.get(StaticRepository);
    await createTestIndexes(connection, [{ collection: 'static_strings', keys: { code: 1 }, options: { unique: true } }]);
    const id = randomUUID();
    assert.equal((await repository.create({ _id: id, code: 'one' }))._id, id);
    assert.equal((await repository.findById(id))?.code, 'one');
    await assert.rejects(repository.create({ _id: randomUUID(), code: 'one' }), DatabaseConflictError);
  } finally {
    await connection.dropDatabase();
    await app.close();
  }
}, 15000);

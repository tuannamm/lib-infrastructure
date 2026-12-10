import 'reflect-metadata';
import { test } from '@jest/globals';
import assert from 'node:assert/strict';
import { DatabaseModule, Entity, Field, MongoDBRepository } from '../src';
import { getEntityDefinition } from '../src/lib/entity';

@Entity({ indexes: [{ fields: { tenant: 1, code: 1 }, options: { unique: true } }] })
class Entry {
  @Field({ type: String, required: true })
  _id!: string;

  @Field({ type: String })
  tenant!: string;

  @Field({ type: String })
  code!: string;
}
class EntryRepository extends MongoDBRepository<Entry> {
  readonly entity = Entry;
}

test('dynamic collection schemas are explicit, cached per collection and preserve string ids and compound indexes', () => {
  assert.throws(() => getEntityDefinition(Entry), /supplied at repository registration/);
  const first = getEntityDefinition(Entry, 'entries_a');
  const second = getEntityDefinition(Entry, 'entries_b');
  assert.equal(first.schema, getEntityDefinition(Entry, 'entries_a').schema);
  assert.notEqual(first.schema, second.schema);
  assert.equal(first.schema.get('collection'), 'entries_a');
  assert.equal(second.schema.get('collection'), 'entries_b');
  assert.equal(first.schema.path('_id').instance, 'String');
  assert.deepEqual(first.schema.indexes()[0][0], { tenant: 1, code: 1 });
  assert.equal(first.schema.indexes()[0][1].unique, true);
});

test('registration validates runtime collection values and rejects conflicting repository overrides', () => {
  for (const collection of [undefined, null, '', '  ', 'system.entries', 'bad\0name', 42]) {
    assert.throws(() => DatabaseModule.forFeature([
      { repository: EntryRepository, collection: collection as string },
    ]), /Invalid entity collection/);
  }
  assert.throws(() => DatabaseModule.forFeature([
    { repository: EntryRepository, collection: 'a' },
    { repository: EntryRepository, collection: 'b' },
  ]), /Conflicting collections/);
  const feature = DatabaseModule.forFeature([
    { repository: EntryRepository, collection: 'a' },
    { repository: EntryRepository, collection: 'a' },
  ]);
  assert.equal(feature.providers!.filter(provider => provider === EntryRepository).length, 1);
});

test('an explicit registration overrides a static entity collection without changing its default', () => {
  @Entity({ collection: 'static_entries' })
  class StaticEntry {}
  assert.equal(getEntityDefinition(StaticEntry, 'override_entries').collection, 'override_entries');
  assert.equal(getEntityDefinition(StaticEntry).collection, 'static_entries');
});

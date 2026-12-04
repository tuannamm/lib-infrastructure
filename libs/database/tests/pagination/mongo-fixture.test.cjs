const { test } = require('node:test');
const assert = require('node:assert/strict');
const { createMongoFixture } = require('./mongo-adapter.cjs');
const { docs, ordered } = require('./fixtures.cjs');

test('isolated real Mongo fixture: seed, mutate, collation/indexes and cleanup', { timeout: 30000 }, async () => {
  const fixture = await createMongoFixture();
  const dbName = fixture.model.db.name;
  try {
    assert.match(dbName, /^pagination_test_[a-f0-9]{32}$/);
    await fixture.seed(docs(8));
    assert.equal(await fixture.model.countDocuments(), 8);
    await fixture.remove([docs(8)[0]._id]);
    assert.equal(await fixture.model.countDocuments(), 7);
    await fixture.insert([docs(8)[0]]);
    assert.equal(await fixture.model.countDocuments(), 8);
    const indexes = await fixture.model.collection.indexes();
    assert.equal(indexes.length, 7);
    const titleIndexes = indexes.filter((index) => index.key.title);
    assert.equal(titleIndexes.length, 2);
    assert.ok(titleIndexes.every((index) => index.collation.locale === 'vi' && index.collation.strength === 2));
    // Check the independent oracle against Mongo's real locale and scalar ordering.
    const rows = docs(67);
    await fixture.seed(rows);
    for (const sort of ['number', 'createdAt', 'title']) for (const order of ['asc', 'desc']) {
      const sign = order === 'asc' ? 1 : -1;
      let query = fixture.model.find({}).sort({ [sort]: sign, _id: sign });
      if (sort === 'title') query = query.collation({ locale: 'vi', strength: 2 });
      assert.deepEqual((await query.lean()).map((row) => row._id), ordered(rows, sort, order).map((row) => row._id));
    }
    await fixture.seed([]);
    assert.equal(await fixture.model.countDocuments(), 0);
  } finally { await fixture.close(); }
  assert.equal(fixture.model.db.readyState, 0);
});

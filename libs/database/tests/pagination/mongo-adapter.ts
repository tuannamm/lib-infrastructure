const mongoose = require('mongoose');
const { randomUUID } = require('node:crypto');

async function createMongoFixture() {
  // Same URI override and UUID database isolation as database/tests/database.integration.spec.ts.
  // No default URI here: require an explicit isolated target, never the developer DB.
  const uri = process.env.DATABASE_TEST_MONGO_URI;
  if (!uri) throw new Error('Set DATABASE_TEST_MONGO_URI to an isolated test MongoDB');
  const connection = mongoose.createConnection(uri, {
    dbName: `pagination_test_${randomUUID().replaceAll('-', '')}`,
    serverSelectionTimeoutMS: 10000,
  });
  try {
    await connection.asPromise();
    const schema = new mongoose.Schema({
      _id: String, number: { type: Number, required: true },
      createdAt: { type: Date, required: true }, title: { type: String, required: true },
      tenant: { type: String, required: true }, deletedAt: { type: Date, default: null },
      status: { type: String, required: true },
    }, { versionKey: false, autoIndex: false });
    const model = connection.model('PaginationConformance', schema);
    await model.createCollection();
    for (const field of ['number', 'createdAt', 'title']) {
      for (const withStatus of [false, true]) {
        const keys = { tenant: 1, deletedAt: 1, ...(withStatus ? { status: 1 } : {}), [field]: 1, _id: 1 };
        await model.collection.createIndex(keys, field === 'title' ? { collation: { locale: 'vi', strength: 2 } } : {});
      }
    }
    return {
      model,
      seed: async (docs) => { await model.deleteMany({}); if (docs.length) await model.insertMany(docs); },
      insert: async (docs) => { if (docs.length) await model.insertMany(docs); },
      remove: async (ids) => { await model.deleteMany({ _id: { $in: ids } }); },
      close: async () => { try { await connection.dropDatabase(); } finally { await connection.close(); } },
    };
  } catch (error) {
    try { if (connection.readyState === 1) await connection.dropDatabase(); }
    finally { await connection.close(); }
    throw error;
  }
}

/** @returns {Promise<import('./contract').Adapter>} */
async function createMongoAdapter() {
  // These are the only production bindings. Do not substitute the reference here.
  const { paginate } = require('../../src');
  const { defineListSpec, PaginationError } = require('@lib-infrastructure/pagination');
  if (typeof paginate !== 'function') throw new Error('Build the P2 database paginate() export first');
  if (typeof defineListSpec !== 'function' || typeof PaginationError !== 'function') {
    throw new Error('Build the P1 pagination exports first');
  }
  const fixture = await createMongoFixture();
  return {
    ...fixture, defineSpec: defineListSpec, PaginationError,
    paginate: (args) => paginate(fixture.model, args),
  };
}
module.exports = { createMongoAdapter, createMongoFixture };

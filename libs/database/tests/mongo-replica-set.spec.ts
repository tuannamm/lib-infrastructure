import { test, jest } from '@jest/globals';
jest.setTimeout(30000);
const assert = require('node:assert/strict');
const {
  buildReplicaSetUri,
  withDatabaseName,
  createMongoReplicaSetGlobalSetup,
  createMongoReplicaSetGlobalTeardown,
} = require('../testing/mongo-replica-set.cjs');

test('buildReplicaSetUri builds replica-set URIs with and without credentials', () => {
  assert.equal(
    buildReplicaSetUri({ port: 27099, replicaSet: 'rs0' }),
    'mongodb://127.0.0.1:27099/?replicaSet=rs0&directConnection=true',
  );
  assert.equal(
    buildReplicaSetUri({
      port: 27099,
      replicaSet: 'rs0',
      username: 'admin',
      password: 'p@ss:word',
      authSource: 'admin',
      dbName: 'project-management',
    }),
    'mongodb://admin:p%40ss%3Aword@127.0.0.1:27099/project-management?authSource=admin&replicaSet=rs0&directConnection=true',
  );
});

test('withDatabaseName sets pathname while preserving replicaSet and directConnection query params', () => {
  assert.equal(
    withDatabaseName(
      'mongodb://127.0.0.1:41234/?replicaSet=rs0&directConnection=true',
      'resource_w1_test',
    ),
    'mongodb://127.0.0.1:41234/resource_w1_test?replicaSet=rs0&directConnection=true',
  );
  assert.equal(
    withDatabaseName(
      'mongodb://admin:admin123@127.0.0.1:41234/?authSource=admin&replicaSet=rs0&directConnection=true',
      'custom_db',
    ),
    'mongodb://admin:admin123@127.0.0.1:41234/custom_db?authSource=admin&replicaSet=rs0&directConnection=true',
  );
});

test('globalSetup and globalTeardown factories return async functions', () => {
  assert.equal(typeof createMongoReplicaSetGlobalSetup(), 'function');
  assert.equal(typeof createMongoReplicaSetGlobalTeardown(), 'function');
});

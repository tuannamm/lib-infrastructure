'use strict';

const {
  createMongoReplicaSetGlobalSetup,
} = require('../testing/mongo-replica-set.cjs');

module.exports = createMongoReplicaSetGlobalSetup({
  image: 'mongo:7',
  replicaSet: 'rs0',
  username: 'admin',
  password: 'admin123',
  envVar: 'DATABASE_TEST_MONGO_URI',
});

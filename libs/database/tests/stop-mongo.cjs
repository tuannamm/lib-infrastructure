'use strict';

const {
  createMongoReplicaSetGlobalTeardown,
} = require('../testing/mongo-replica-set.cjs');

module.exports = createMongoReplicaSetGlobalTeardown();

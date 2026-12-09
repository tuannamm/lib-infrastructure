'use strict';

const {
  acquireTestInfra,
} = require('@lib-infrastructure/jest-preset/test-infra');

module.exports = async () => {
  const infra = await acquireTestInfra({
    project: 'lib-database',
    suite: 'integration',
    services: ['mongo'],
  });
  global.__PMTEST_DATABASE_INFRA__ = infra;
  process.env.DATABASE_TEST_MONGO_URI = infra.mongo.uri;
};

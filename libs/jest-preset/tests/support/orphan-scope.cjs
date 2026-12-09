const { acquireTestInfra } = require('../../test-infra/index.cjs');
const { withRedisConnection } = require('../../test-infra/probes.cjs');

(async () => {
  const scope = await acquireTestInfra({
    project: 'jest-preset', suite: 'kill-proof',
    services: JSON.parse(process.env.ORPHAN_SERVICES || '["redis"]'),
    mode: process.env.ORPHAN_MODE || 'disposable',
  });
  process.once('SIGTERM', () => scope.cleanup().finally(() => process.exit()));
  if (scope.mongo) {
    const { MongoClient } = require('mongodb');
    const client = new MongoClient(scope.mongo.uri);
    try { await client.connect(); await client.db().collection('orphan').insertOne({ value: 1 }); }
    finally { await client.close(); }
  }
  if (scope.redis) await withRedisConnection(scope.redis.uri, 5000, (command) => command(['SET', scope.redis.key('orphan'), 'value']));
  process.send({ scopeId: scope.scopeId, mongo: scope.mongo, rabbitmq: scope.rabbitmq, redis: scope.redis });
  setInterval(() => {}, 1000);
})().catch((error) => { process.send({ error: error.message }); process.exitCode = 1; });

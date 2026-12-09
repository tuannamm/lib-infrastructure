import { fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MongoClient } from 'mongodb';
const { acquireTestInfra, reapExpiredTestScopes } = require('../test-infra/index.cjs');
const { withRedisConnection } = require('../test-infra/probes.cjs');

it('reclaims a killed shared scope while retaining a live scope and non-test Mongo/RabbitMQ state', async () => {
  const directory = mkdtempSync(join(tmpdir(), 'ti5f-shared-lease-'));
  const control = await acquireTestInfra({ project: 'jest-preset', suite: 'control', services: ['mongo', 'rabbitmq', 'redis'], mode: 'shared' });
  const child = fork(join(__dirname, 'support/orphan-scope.cjs'), [], {
    env: { ...process.env, PMTEST_LEASE_DIR: directory, PMTEST_LEASE_TTL_MS: '1000', ORPHAN_MODE: 'shared', ORPHAN_SERVICES: '["mongo","rabbitmq","redis"]' },
    stdio: ['ignore', 'ignore', 'pipe', 'ipc'],
  });
  const client = new MongoClient(control.mongo.baseUri);
  try {
    await client.connect();
    await client.db(control.mongo.dbName).collection('control').insertOne({ value: 'keep' });
    await withRedisConnection(control.redis.uri, 5000, (command: any) => command(['SET', control.redis.key('control'), 'keep']));
    const [orphan] = await once(child, 'message');
    expect(orphan.error).toBeUndefined();
    const exited = once(child, 'exit'); child.kill('SIGKILL'); await exited;
    await new Promise((resolve) => setTimeout(resolve, 1200));
    expect((await reapExpiredTestScopes({ directory })).removed).toEqual([orphan.scopeId]);
    const names = (await client.db('admin').command({ listDatabases: 1 })).databases.map((db: any) => db.name);
    expect(names).not.toContain(orphan.mongo.dbName);
    expect(names).toContain('admin');
    expect(await client.db(control.mongo.dbName).collection('control').findOne({ value: 'keep' })).not.toBeNull();
    const status = async (vhost: string) => (await fetch(`${control.rabbitmq.managementUrl}/api/vhosts/${encodeURIComponent(vhost)}`, {
      headers: { authorization: `Basic ${Buffer.from(`${control.rabbitmq.user}:${control.rabbitmq.password}`).toString('base64')}` },
    })).status;
    expect(await status(orphan.rabbitmq.vhost)).toBe(404);
    expect(await status(control.rabbitmq.vhost)).toBe(200);
    expect(await status('/')).toBe(200);
    await withRedisConnection(control.redis.uri, 5000, async (command: any) => {
      expect(await command(['GET', orphan.redis.keyPrefix + 'orphan'])).toBeNull();
      expect(await command(['GET', control.redis.key('control')])).toBe('keep');
    });
  } finally {
    if (child.exitCode === null && child.signalCode === null) {
      const exited = once(child, 'exit'); child.kill('SIGTERM'); await exited;
    }
    await client.close();
    await control.cleanup();
    await reapExpiredTestScopes({ directory, now: Date.now() + 10_000 });
    rmSync(directory, { recursive: true, force: true });
  }
}, 150_000);

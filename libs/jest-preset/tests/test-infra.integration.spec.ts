import { execFileSync, fork } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as amqp from 'amqplib';
import { MongoClient } from 'mongodb';
const { acquireTestInfra, reapExpiredTestScopes } = require('../test-infra/index.cjs');
const { withRedisConnection } = require('../test-infra/probes.cjs');

describe('jest-preset standalone test-infra integration', () => {
  jest.setTimeout(150_000);

  it('reclaims an expired disposable scope after SIGKILL without touching shared containers', async () => {
    const directory = mkdtempSync(join(tmpdir(), 'ti5f-killed-'));
    const child = fork(join(__dirname, 'support/orphan-scope.cjs'), [], {
      env: { ...process.env, PMTEST_LEASE_DIR: directory, PMTEST_LEASE_TTL_MS: '1000' },
      stdio: ['ignore', 'ignore', 'pipe', 'ipc'],
    });
    let scopeId: string | undefined;
    try {
      const [message] = await once(child, 'message');
      expect(message.error).toBeUndefined();
      scopeId = message.scopeId;
      const exited = once(child, 'exit');
      child.kill('SIGKILL');
      await exited;
      await new Promise((resolve) => setTimeout(resolve, 1200));
      expect((await reapExpiredTestScopes({ directory })).removed).toContain(scopeId);
      expect(execFileSync('docker', ['ps', '-aq', '--filter', `label=pmtest.scope=${scopeId}`], { encoding: 'utf8' }).trim()).toBe('');
    } finally {
      if (child.exitCode === null && child.signalCode === null) {
        const exited = once(child, 'exit'); child.kill('SIGTERM'); await exited;
      }
      await reapExpiredTestScopes({ directory, now: Date.now() + 10_000 });
      rmSync(directory, { recursive: true, force: true });
    }
  });

  it('falls back to disposable containers (TI-D3) and removes them idempotently', async () => {
    const scope = await acquireTestInfra({
      project: 'jest-preset',
      suite: 'disp-test',
      services: ['mongo', 'rabbitmq', 'redis'],
      mode: 'disposable',
    });
    expect(scope.mode).toBe('disposable');
    expect(scope.mongo?.shared).toBe(false);
    expect(scope.rabbitmq?.shared).toBe(false);
    expect(scope.redis?.shared).toBe(false);

    try {
      const mc = new MongoClient(scope.mongo!.uri);
      await mc.connect();
      try {
        await mc.db().collection('disp').insertOne({ ok: true });
      } finally {
        await mc.close();
      }
      const conn = await amqp.connect(scope.rabbitmq!.uri);
      await conn.close();
      await withRedisConnection(scope.redis!.uri, 5000, async (cmd: any) => {
        expect(await cmd(['PING'])).toBe('PONG');
      });
    } finally {
      await scope.cleanup();
      await scope.cleanup(); // Idempotent second call
    }

    const leftover = execFileSync(
      'docker',
      ['ps', '-a', '--filter', `label=pmtest.scope=${scope.scopeId}`, '--format', '{{.ID}}'],
      { encoding: 'utf8' },
    ).trim();
    expect(leftover).toBe('');
  });
});

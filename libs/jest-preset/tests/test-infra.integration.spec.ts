import { execFileSync, fork } from 'node:child_process';
import { createHmac } from 'node:crypto';
import { once } from 'node:events';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import * as amqp from 'amqplib';
import { MongoClient } from 'mongodb';
const { acquireTestInfra, reapExpiredTestScopes } = require('../test-infra/index.cjs');
const { signS3Request, withRedisConnection } = require('../test-infra/probes.cjs');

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

  it('starts disposable MinIO, creates bucket, accepts presigned POST upload, and cleans up', async () => {
    const scope = await acquireTestInfra({
      project: 'jest-preset',
      suite: 'disp-minio',
      services: ['minio'],
      mode: 'disposable',
    });
    expect(scope.mode).toBe('disposable');
    expect(scope.minio?.shared).toBe(false);
    const minio = scope.minio!;

    try {
      const bucket = await minio.createBucket('pm-files');
      expect(bucket).toBe('pm-files');

      const now = new Date();
      const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
      const dateStamp = amzDate.slice(0, 8);
      const credential = `${minio.accessKey}/${dateStamp}/${minio.region}/s3/aws4_request`;
      const expiration = new Date(now.getTime() + 300_000).toISOString();
      const key = 'task-attachments/task/fm-1/file-1';
      const policy = {
        expiration,
        conditions: [
          { bucket },
          ['eq', '$key', key],
          ['eq', '$Content-Type', 'text/plain'],
          ['content-length-range', 1, 1024],
          { 'x-amz-algorithm': 'AWS4-HMAC-SHA256' },
          { 'x-amz-credential': credential },
          { 'x-amz-date': amzDate },
        ],
      };
      const policyB64 = Buffer.from(JSON.stringify(policy)).toString('base64');
      const hmac = (k: string | Buffer, data: string) =>
        createHmac('sha256', k).update(data).digest();
      const kSigning = hmac(
        hmac(hmac(hmac(`AWS4${minio.secretKey}`, dateStamp), minio.region), 's3'),
        'aws4_request',
      );
      const signature = hmac(kSigning, policyB64).toString('hex');

      const buildForm = (payload: string) => {
        const form = new FormData();
        form.set('bucket', bucket);
        form.set('key', key);
        form.set('Content-Type', 'text/plain');
        form.set('x-amz-algorithm', 'AWS4-HMAC-SHA256');
        form.set('x-amz-credential', credential);
        form.set('x-amz-date', amzDate);
        form.set('policy', policyB64);
        form.set('x-amz-signature', signature);
        form.set('file', new Blob([payload], { type: 'text/plain' }), 'hello.txt');
        return form;
      };

      const uploadRes = await fetch(`${minio.endpoint}/${bucket}`, {
        method: 'POST',
        body: buildForm('hello fm-minio'),
      });
      expect([200, 204]).toContain(uploadRes.status);

      const getUrl = `${minio.endpoint}/${bucket}/${key}`;
      const getRes = await fetch(getUrl, {
        headers: signS3Request({
          method: 'GET',
          url: getUrl,
          accessKey: minio.accessKey,
          secretKey: minio.secretKey,
          region: minio.region,
        }),
      });
      expect(getRes.status).toBe(200);
      expect(await getRes.text()).toBe('hello fm-minio');

      const oversizeRes = await fetch(`${minio.endpoint}/${bucket}`, {
        method: 'POST',
        body: buildForm('x'.repeat(2048)),
      });
      expect(oversizeRes.status).toBe(400);
    } finally {
      await scope.cleanup();
      await scope.cleanup();
    }

    const leftover = execFileSync(
      'docker',
      ['ps', '-a', '--filter', `label=pmtest.scope=${scope.scopeId}`, '--format', '{{.ID}}'],
      { encoding: 'utf8' },
    ).trim();
    expect(leftover).toBe('');
  });
});

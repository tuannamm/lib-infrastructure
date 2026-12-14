import { createHmac } from 'node:crypto';
import { mkdtempSync, readdirSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import * as path from 'node:path';

const { sourceModuleNameMapper } = require('../src/index.cjs');
const {
  ALL_SERVICES,
  SHARED_CONTAINERS,
  acquireTestInfra,
  buildMinioBucketName,
  buildMongoDbName,
  buildScopeId,
  getSharedInfraConfig,
  withMongoDatabaseName,
  withRabbitMQVhost,
} = require('../test-infra/index.cjs');
const {
  createMinioBucket,
  deleteMinioBuckets,
  encodeRespCommand,
  parseListObjectsV2Xml,
  parseRespBuffer,
  probeMinio,
  signCentrifugoClientToken,
  removeCentrifugoHistories,
} = require('../test-infra/probes.cjs');

function xmlEscape(value: string): string {
  return value
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&apos;');
}

async function withMockMinioServer(
  fn: (ctx: {
    endpoint: string;
    buckets: Map<string, Map<string, string>>;
    requests: Array<{ method: string; url: string; authorization?: string }>;
    setHealthStatus: (code: number) => void;
    setNextError: (status: number | null) => void;
  }) => Promise<void>,
): Promise<void> {
  const buckets = new Map<string, Map<string, string>>();
  const requests: Array<{ method: string; url: string; authorization?: string }> = [];
  let healthStatus = 200;
  let nextError: number | null = null;

  const server = createServer((req, res) => {
    const method = req.method || 'GET';
    const rawUrl = req.url || '/';
    requests.push({
      method,
      url: rawUrl,
      authorization:
        typeof req.headers.authorization === 'string'
          ? req.headers.authorization
          : undefined,
    });

    if (rawUrl === '/minio/health/live') {
      res.writeHead(healthStatus).end();
      return;
    }

    if (nextError !== null) {
      const status = nextError;
      nextError = null;
      res.writeHead(status, { 'content-type': 'text/plain' }).end('Injected error');
      return;
    }

    const parsed = new URL(rawUrl, 'http://127.0.0.1');
    const parts = parsed.pathname.slice(1).split('/').filter(Boolean);
    const bucket = parts[0] ? decodeURIComponent(parts[0]) : '';
    const key =
      parts.length > 1 ? parts.slice(1).map((p) => decodeURIComponent(p)).join('/') : '';

    if (method === 'PUT' && bucket && !key) {
      if (buckets.has(bucket)) {
        res
          .writeHead(409, { 'content-type': 'application/xml' })
          .end('<Error><Code>BucketAlreadyOwnedByYou</Code></Error>');
        return;
      }
      buckets.set(bucket, new Map());
      res.writeHead(200).end();
      return;
    }

    if (method === 'GET' && bucket && !key && parsed.searchParams.get('list-type') === '2') {
      const store = buckets.get(bucket);
      if (!store) {
        res
          .writeHead(404, { 'content-type': 'application/xml' })
          .end('<Error><Code>NoSuchBucket</Code></Error>');
        return;
      }
      const allKeys = [...store.keys()].sort();
      const token = parsed.searchParams.get('continuation-token');
      const remaining = token ? allKeys.filter((k) => k >= token) : allKeys;
      const page = remaining.slice(0, 2);
      const isTruncated = remaining.length > 2;
      const contents = page
        .map((k) => `<Contents><Key>${xmlEscape(k)}</Key></Contents>`)
        .join('');
      const nextTag = isTruncated
        ? `<NextContinuationToken>${xmlEscape(remaining[2])}</NextContinuationToken>`
        : '';
      res
        .writeHead(200, { 'content-type': 'application/xml' })
        .end(
          `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>${isTruncated}</IsTruncated>${nextTag}${contents}</ListBucketResult>`,
        );
      return;
    }

    if (method === 'DELETE' && bucket && key) {
      const store = buckets.get(bucket);
      if (!store || !store.has(key)) {
        res.writeHead(404).end();
        return;
      }
      store.delete(key);
      res.writeHead(204).end();
      return;
    }

    if (method === 'DELETE' && bucket && !key) {
      const store = buckets.get(bucket);
      if (!store) {
        res.writeHead(404).end();
        return;
      }
      if (store.size > 0) {
        res
          .writeHead(409, { 'content-type': 'application/xml' })
          .end('<Error><Code>BucketNotEmpty</Code></Error>');
        return;
      }
      buckets.delete(bucket);
      res.writeHead(204).end();
      return;
    }

    res.writeHead(400).end('Unsupported mock S3 request');
  });

  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  try {
    const port = (server.address() as { port: number }).port;
    await fn({
      endpoint: `http://127.0.0.1:${port}`,
      buckets,
      requests,
      setHealthStatus: (code) => {
        healthStatus = code;
      },
      setNextError: (status) => {
        nextError = status;
      },
    });
  } finally {
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }
}

describe('jest-preset test-infra unit tests', () => {
  it.each([
    [503, {}],
    [200, { error: { code: 100, message: 'failed' } }],
    [200, {}],
  ])('reports Centrifugo cleanup failure for HTTP %s and body %j', async (status, body) => {
    const server = createServer((_request, response) => {
      response.writeHead(status, { 'content-type': 'application/json' }).end(JSON.stringify(body));
    });
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    try {
      const port = (server.address() as { port: number }).port;
      await expect(removeCentrifugoHistories(`http://127.0.0.1:${port}/api`, 'test', ['t_scope#user'])).rejects.toThrow(/Centrifugo history removal/);
    } finally { await new Promise<void>((resolve) => server.close(() => resolve())); }
  });
  it('maps @lib-infrastructure/jest-preset/test-infra in sourceModuleNameMapper', () => {
    const mapper = sourceModuleNameMapper();
    expect(mapper['^@lib-infrastructure/jest-preset/test-infra$']).toBe(
      path.resolve(__dirname, '../test-infra/index.cjs'),
    );
  });

  it('builds sanitized unique scopeIds <= 40 chars', () => {
    jest.spyOn(Date, 'now').mockReturnValue(1_800_000_000_000);
    const stamp = Date.now().toString(36);
    const id = buildScopeId('w-manage-approval', 'approval-integration', 'ab12cd34');
    expect(id).toBe(`t_${stamp}_w_manage_approv_ab12cd34`);
    expect(id.length).toBeLessThanOrEqual(40);
    expect(id).toMatch(/^t_[a-z0-9_]+$/);

    const noSuite = buildScopeId('W-Resource-Management', undefined, 'deadbeef');
    expect(noSuite).toBe(`t_${stamp}_w_resour_deadbeef`);
    expect(noSuite.length).toBeLessThanOrEqual(40);

    const a = buildScopeId('w-manage-approval', 'suite');
    const b = buildScopeId('w-manage-approval', 'suite');
    expect(a).not.toBe(b);
  });

  it('caps buildMongoDbName at 63 UTF-8 bytes even for very long subNames', () => {
    const scopeId = buildScopeId('w-manage-approval', 'integration', '1234abcd');
    expect(buildMongoDbName(scopeId)).toBe(scopeId);
    const sub = buildMongoDbName(scopeId, 'very_long_secondary_database_name_for_testing');
    expect(Buffer.byteLength(sub, 'utf8')).toBeLessThanOrEqual(63);
    expect(sub.startsWith(`${scopeId}_`)).toBe(true);

    const hugeScope = 't_' + 'a'.repeat(55);
    const capped = buildMongoDbName(hugeScope, 'extra_sub_name_overflow');
    expect(Buffer.byteLength(capped, 'utf8')).toBeLessThanOrEqual(63);
  });

  it('rewrites MongoDB database name and RabbitMQ vhost while preserving credentials and query params', () => {
    expect(
      withMongoDatabaseName(
        'mongodb://user:p%40ss@127.0.0.1:27117/?replicaSet=rs0&directConnection=true',
        't_proj_suite_1234',
      ),
    ).toBe(
      'mongodb://user:p%40ss@127.0.0.1:27117/t_proj_suite_1234?replicaSet=rs0&directConnection=true',
    );

    expect(
      withRabbitMQVhost('amqp://guest:guest@127.0.0.1:25672', 't_proj_1234'),
    ).toBe('amqp://guest:guest@127.0.0.1:25672/t_proj_1234');
  });

  it('reads default non-standard ports and respects PMTEST_* overrides', () => {
    const defaults = getSharedInfraConfig({});
    expect(ALL_SERVICES).toEqual([
      'mongo',
      'rabbitmq',
      'redis',
      'keycloak',
      'centrifugo',
      'minio',
    ]);
    expect(SHARED_CONTAINERS).toEqual({
      mongo: 'pmtest-mongodb',
      rabbitmq: 'pmtest-rabbitmq',
      redis: 'pmtest-redis',
      keycloak: 'pmtest-keycloak',
      centrifugo: 'pmtest-centrifugo',
      minio: 'pmtest-minio',
    });
    expect(defaults.mongoPort).toBe(27117);
    expect(defaults.rabbitmqPort).toBe(25672);
    expect(defaults.rabbitmqManagementPort).toBe(35672);
    expect(defaults.redisPort).toBe(26379);
    expect(defaults.keycloakPort).toBe(28081);
    expect(defaults.centrifugoPort).toBe(28000);
    expect(defaults.minioPort).toBe(29000);
    expect(defaults.mongoUri).toBe(
      'mongodb://127.0.0.1:27117/?replicaSet=rs0&directConnection=true',
    );
    expect(defaults.rabbitmqUri).toBe('amqp://guest:guest@127.0.0.1:25672');
    expect(defaults.redisUri).toBe('redis://127.0.0.1:26379');
    expect(defaults.minioEndpoint).toBe('http://127.0.0.1:29000');
    expect(defaults.minioAccessKey).toBe('pmtest-minio');
    expect(defaults.minioSecretKey).toBe('pmtest-minio-secret');
    expect(defaults.minioRegion).toBe('us-east-1');

    const overridden = getSharedInfraConfig({
      PMTEST_HOST: 'localhost',
      PMTEST_MONGO_PORT: '37117',
      PMTEST_RABBITMQ_PORT: '35670',
      PMTEST_RABBITMQ_MGMT_PORT: '45672',
      PMTEST_REDIS_PORT: '36379',
      PMTEST_KEYCLOAK_PORT: '38081',
      PMTEST_CENTRIFUGO_PORT: '38000',
      PMTEST_MINIO_PORT: '39000',
      PMTEST_MINIO_ACCESS_KEY: 'custom-ak',
      PMTEST_MINIO_SECRET_KEY: 'custom-sk',
      PMTEST_MINIO_REGION: 'eu-west-1',
    });
    expect(overridden.mongoUri).toBe(
      'mongodb://localhost:37117/?replicaSet=rs0&directConnection=true',
    );
    expect(overridden.rabbitmqUri).toBe('amqp://guest:guest@localhost:35670');
    expect(overridden.rabbitmqManagementUrl).toBe('http://localhost:45672');
    expect(overridden.redisUri).toBe('redis://localhost:36379');
    expect(overridden.keycloakUrl).toBe('http://localhost:38081');
    expect(overridden.centrifugoWsUrl).toBe(
      'ws://localhost:38000/connection/websocket',
    );
    expect(overridden.minioEndpoint).toBe('http://localhost:39000');
    expect(overridden.minioAccessKey).toBe('custom-ak');
    expect(overridden.minioSecretKey).toBe('custom-sk');
    expect(overridden.minioRegion).toBe('eu-west-1');
  });

  it('encodes and parses RESP replies including UTF-8 multibyte strings, nulls, and nested SCAN arrays', () => {
    const wire = encodeRespCommand(['SET', 't:k1', 'xin chào']);
    expect(wire.toString('utf8')).toBe(
      '*3\r\n$3\r\nSET\r\n$4\r\nt:k1\r\n$9\r\nxin chào\r\n',
    );

    const pong = parseRespBuffer(Buffer.from('+PONG\r\n'));
    expect(pong).toEqual({ value: 'PONG', nextOffset: 7 });

    const err = parseRespBuffer(Buffer.from('-ERR bad\r\n'));
    expect(err?.value).toBeInstanceOf(Error);
    expect(err?.value.message).toBe('ERR bad');

    const intReply = parseRespBuffer(Buffer.from(':42\r\n'));
    expect(intReply).toEqual({ value: 42, nextOffset: 5 });

    const nilReply = parseRespBuffer(Buffer.from('$-1\r\n'));
    expect(nilReply).toEqual({ value: null, nextOffset: 5 });

    const scanBuf = Buffer.from(
      '*2\r\n$1\r\n0\r\n*2\r\n$4\r\nk1\r\n\r\n$9\r\nxin chào\r\n',
    );
    const partial = parseRespBuffer(scanBuf.subarray(0, 12));
    expect(partial).toBeNull();
    const full = parseRespBuffer(scanBuf);
    expect(full).toEqual({
      value: ['0', ['k1\r\n', 'xin chào']],
      nextOffset: scanBuf.length,
    });
  });

  it('signs verifiable HS256 Centrifugo client JWTs', () => {
    const token = signCentrifugoClientToken('my-secret', 'user-123', {
      ttlSeconds: 120,
      channels: ['t_scope#user-123'],
    });
    const [headerB64, payloadB64, sigB64] = token.split('.');
    const header = JSON.parse(Buffer.from(headerB64, 'base64url').toString('utf8'));
    const payload = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8'));
    const expectedSig = createHmac('sha256', 'my-secret')
      .update(`${headerB64}.${payloadB64}`)
      .digest('base64url');
    expect(header).toEqual({ alg: 'HS256', typ: 'JWT' });
    expect(payload.sub).toBe('user-123');
    expect(payload.channels).toEqual(['t_scope#user-123']);
    expect(payload.exp - payload.iat).toBe(120);
    expect(sigB64).toBe(expectedSig);
  });

  it('validates acquireTestInfra options', async () => {
    await expect(acquireTestInfra({ project: '', services: ['mongo'] })).rejects.toThrow(
      /project/,
    );
    await expect(acquireTestInfra({ project: 'p', services: [] })).rejects.toThrow(
      /services/,
    );
    await expect(
      acquireTestInfra({ project: 'p', services: ['unknown' as any] }),
    ).rejects.toThrow(/Invalid test infra service/);
    await expect(
      acquireTestInfra({ project: 'p', services: ['mongo'], mode: 'bad' as any }),
    ).rejects.toThrow(/mode/);
  });

  it('builds DNS-safe MinIO bucket names <= 63 chars with deterministic overflow hashing', () => {
    const scopeId = buildScopeId('W-File-Mgmt', 'Int_Test', 'ab12cd34');
    const bucket = buildMinioBucketName(scopeId);
    expect(bucket).toMatch(/^[a-z0-9][a-z0-9-]*[a-z0-9]$/);
    expect(bucket).not.toContain('_');
    expect(bucket.length).toBeLessThanOrEqual(63);

    const sub = buildMinioBucketName(scopeId, 'Extra_Files!');
    expect(sub).toBe(`${bucket}-extra-files`);
    expect(sub.length).toBeLessThanOrEqual(63);

    const hugeScope = 't_' + 'a'.repeat(58);
    const capped = buildMinioBucketName(hugeScope, 'very_long_sub_bucket_overflow');
    expect(capped.length).toBeLessThanOrEqual(63);
    expect(capped).toMatch(/^[a-z0-9-]+$/);
    expect(buildMinioBucketName('___', '---')).toBe('t-scope');
  });

  it('parses S3 ListObjectsV2 XML including entities and pagination token', () => {
    const parsed = parseListObjectsV2Xml(
      `<ListBucketResult>
        <IsTruncated>true</IsTruncated>
        <NextContinuationToken>tok&amp;1</NextContinuationToken>
        <Contents><Key>task/a &amp; b &lt;1&gt; &#39;x&#39;.txt</Key></Contents>
        <Contents><Key>task/plain.pdf</Key></Contents>
      </ListBucketResult>`,
    );
    expect(parsed).toEqual({
      keys: ["task/a & b <1> 'x'.txt", 'task/plain.pdf'],
      isTruncated: true,
      nextContinuationToken: 'tok&1',
    });
  });

  it('probes MinIO health, creates buckets idempotently, and deletes paginated objects and buckets', async () => {
    await withMockMinioServer(async ({ endpoint, buckets, requests, setHealthStatus, setNextError }) => {
      expect(await probeMinio(endpoint, 1000)).toBe(true);
      setHealthStatus(503);
      expect(await probeMinio(endpoint, 1000)).toBe(false);
      setHealthStatus(200);

      await createMinioBucket(endpoint, 'ak', 'sk', 'us-east-1', 't-scope-1');
      await createMinioBucket(endpoint, 'ak', 'sk', 'us-east-1', 't-scope-1'); // 409 BucketAlreadyOwnedByYou
      expect(buckets.has('t-scope-1')).toBe(true);
      expect(requests.find((r) => r.method === 'PUT')?.authorization).toMatch(
        /^AWS4-HMAC-SHA256 Credential=ak\/\d{8}\/us-east-1\/s3\/aws4_request/,
      );

      setNextError(500);
      await expect(
        createMinioBucket(endpoint, 'ak', 'sk', 'us-east-1', 't-scope-fail'),
      ).rejects.toThrow(/Failed to create MinIO bucket/);

      buckets.get('t-scope-1')!.set('task/1/hello world & more!.txt', 'a');
      buckets.get('t-scope-1')!.set('task/2/file(1).pdf', 'b');
      buckets.get('t-scope-1')!.set('task/3/c.png', 'c');
      await deleteMinioBuckets(endpoint, 'ak', 'sk', 'us-east-1', [
        't-scope-1',
        't-scope-missing',
      ]);
      expect(buckets.has('t-scope-1')).toBe(false);

      buckets.set('t-scope-err', new Map([['k1', 'v']]));
      setNextError(500);
      await expect(
        deleteMinioBuckets(endpoint, 'ak', 'sk', 'us-east-1', ['t-scope-err']),
      ).rejects.toThrow(/Failed to list MinIO bucket/);
    });
  });

  it('acquires shared MinIO scope, enforces bucket ownership, and cleans up tracked buckets', async () => {
    const savedEndpoint = process.env.PMTEST_MINIO_ENDPOINT;
    const savedLeaseDir = process.env.PMTEST_LEASE_DIR;
    const leaseDir = mkdtempSync(path.join(tmpdir(), 'ti5f-minio-lease-'));
    try {
      await withMockMinioServer(async ({ endpoint, buckets }) => {
        process.env.PMTEST_MINIO_ENDPOINT = endpoint;
        process.env.PMTEST_LEASE_DIR = leaseDir;

        const scope = await acquireTestInfra({
          project: 'fm-test',
          suite: 'minio',
          services: ['minio'],
          mode: 'shared',
        });
        try {
          expect(scope.mode).toBe('shared');
          expect(scope.minio).toBeDefined();
          expect(buckets.has(scope.minio!.bucket)).toBe(true);
          expect(scope.minio!.trackedBuckets).toEqual([scope.minio!.bucket]);

          const extra = await scope.minio!.createBucket(scope.minio!.bucketName('extra'));
          expect(buckets.has(extra)).toBe(true);
          expect(scope.minio!.trackedBuckets).toEqual([scope.minio!.bucket, extra]);

          await expect(scope.minio!.createBucket('pm-files')).rejects.toThrow(
            /Refusing non-test MinIO bucket/,
          );
          expect(() => scope.minio!.trackBucket('pm-files')).toThrow(
            /Refusing non-test MinIO bucket/,
          );

          buckets.get(scope.minio!.bucket)!.set('task-attachments/task/t1/f1', 'data');
        } finally {
          await scope.cleanup();
        }
        expect(buckets.size).toBe(0);
        expect(readdirSync(leaseDir)).toEqual([]);
      });
    } finally {
      if (savedEndpoint === undefined) delete process.env.PMTEST_MINIO_ENDPOINT;
      else process.env.PMTEST_MINIO_ENDPOINT = savedEndpoint;
      if (savedLeaseDir === undefined) delete process.env.PMTEST_LEASE_DIR;
      else process.env.PMTEST_LEASE_DIR = savedLeaseDir;
      rmSync(leaseDir, { recursive: true, force: true });
    }
  });
});

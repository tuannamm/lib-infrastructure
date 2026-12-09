import { createHmac } from 'node:crypto';
import { createServer } from 'node:http';
import * as path from 'node:path';

const { sourceModuleNameMapper } = require('../src/index.cjs');
const {
  ALL_SERVICES,
  SHARED_CONTAINERS,
  acquireTestInfra,
  buildMongoDbName,
  buildScopeId,
  getSharedInfraConfig,
  withMongoDatabaseName,
  withRabbitMQVhost,
} = require('../test-infra/index.cjs');
const {
  encodeRespCommand,
  parseRespBuffer,
  signCentrifugoClientToken,
  removeCentrifugoHistories,
} = require('../test-infra/probes.cjs');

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
    ]);
    expect(SHARED_CONTAINERS).toEqual({
      mongo: 'pmtest-mongodb',
      rabbitmq: 'pmtest-rabbitmq',
      redis: 'pmtest-redis',
      keycloak: 'pmtest-keycloak',
      centrifugo: 'pmtest-centrifugo',
    });
    expect(defaults.mongoPort).toBe(27117);
    expect(defaults.rabbitmqPort).toBe(25672);
    expect(defaults.rabbitmqManagementPort).toBe(35672);
    expect(defaults.redisPort).toBe(26379);
    expect(defaults.keycloakPort).toBe(28081);
    expect(defaults.centrifugoPort).toBe(28000);
    expect(defaults.mongoUri).toBe(
      'mongodb://127.0.0.1:27117/?replicaSet=rs0&directConnection=true',
    );
    expect(defaults.rabbitmqUri).toBe('amqp://guest:guest@127.0.0.1:25672');
    expect(defaults.redisUri).toBe('redis://127.0.0.1:26379');

    const overridden = getSharedInfraConfig({
      PMTEST_HOST: 'localhost',
      PMTEST_MONGO_PORT: '37117',
      PMTEST_RABBITMQ_PORT: '35670',
      PMTEST_RABBITMQ_MGMT_PORT: '45672',
      PMTEST_REDIS_PORT: '36379',
      PMTEST_KEYCLOAK_PORT: '38081',
      PMTEST_CENTRIFUGO_PORT: '38000',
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
});

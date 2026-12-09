import { randomUUID } from 'node:crypto';
import * as amqp from 'amqplib';
import { MongoClient } from 'mongodb';

const {
  acquireTestInfra,
  withTestInfra,
} = require('../test-infra/index.cjs');
const { withRedisConnection } = require('../test-infra/probes.cjs');

async function rmqVhostStatus(
  managementUrl: string,
  user: string,
  password: string,
  vhost: string,
): Promise<number> {
  const auth = Buffer.from(`${user}:${password}`, 'utf8').toString('base64');
  const res = await fetch(
    `${managementUrl}/api/vhosts/${encodeURIComponent(vhost)}`,
    { headers: { authorization: `Basic ${auth}` } },
  );
  return res.status;
}

class SimpleCentrifugoWsClient {
  private readonly ws: WebSocket;
  private readonly openPromise: Promise<void>;
  private nextId = 1;
  private readonly pending = new Map<
    number,
    { resolve: (r: any) => void; reject: (e: Error) => void }
  >();
  private readonly pubs: Array<{ channel: string; data: unknown }> = [];
  private readonly pubWaiters: Array<(p: { channel: string; data: unknown }) => void> = [];

  constructor(url: string) {
    this.ws = new WebSocket(url);
    this.openPromise = new Promise((resolve, reject) => {
      this.ws.addEventListener('open', () => resolve(), { once: true });
      this.ws.addEventListener(
        'error',
        () => reject(new Error('WebSocket error')),
        { once: true },
      );
    });
    this.ws.addEventListener('message', (event) => {
      for (const line of String(event.data).split('\n')) {
        const trimmed = line.trim();
        if (!trimmed) continue;
        const frame = JSON.parse(trimmed);
        if (Object.keys(frame).length === 0) {
          if (this.ws.readyState === WebSocket.OPEN) this.ws.send('{}');
          continue;
        }
        if (typeof frame.id === 'number') {
          const waiter = this.pending.get(frame.id);
          if (waiter) {
            this.pending.delete(frame.id);
            waiter.resolve(frame);
          }
          continue;
        }
        if (frame.push?.pub && frame.push.channel) {
          const item = {
            channel: frame.push.channel,
            data: frame.push.pub.data,
          };
          const waiter = this.pubWaiters.shift();
          if (waiter) waiter(item);
          else this.pubs.push(item);
        }
      }
    });
  }

  async cmd(payload: Record<string, unknown>): Promise<any> {
    await this.openPromise;
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(id);
        reject(new Error(`Centrifugo command ${id} timed out`));
      }, 10_000);
      this.pending.set(id, {
        resolve: (reply) => {
          clearTimeout(timer);
          resolve(reply);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      });
      this.ws.send(JSON.stringify({ id, ...payload }));
    });
  }

  async nextPub(timeoutMs = 10_000): Promise<{ channel: string; data: unknown }> {
    const queued = this.pubs.shift();
    if (queued) return queued;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this.pubWaiters.indexOf(onPub);
        if (idx >= 0) this.pubWaiters.splice(idx, 1);
        reject(new Error('Timed out waiting for publication'));
      }, timeoutMs);
      const onPub = (item: { channel: string; data: unknown }) => {
        clearTimeout(timer);
        resolve(item);
      };
      this.pubWaiters.push(onPub);
    });
  }

  close(): void {
    if (
      this.ws.readyState !== WebSocket.CLOSED &&
      this.ws.readyState !== WebSocket.CLOSING
    ) {
      this.ws.close();
    }
  }
}

describe('jest-preset test-infra integration', () => {
  jest.setTimeout(150_000);

  it('acquires all 5 shared services with name-based isolation and cleans up completely', async () => {
    const scope = await acquireTestInfra({
      project: 'jest-preset',
      suite: 'all-shared',
      services: ['mongo', 'rabbitmq', 'redis', 'keycloak', 'centrifugo'],
      mode: 'shared',
    });
    expect(scope.mode).toBe('shared');
    expect(scope.mongo).toBeDefined();
    expect(scope.rabbitmq).toBeDefined();
    expect(scope.redis).toBeDefined();
    expect(scope.keycloak).toBeDefined();
    expect(scope.centrifugo).toBeDefined();

    const secondaryDb = scope.mongo!.databaseName('secondary');
    const secondaryUri = scope.mongo!.databaseUri('secondary');
    const controlRedisKey = `pmtest-control-${randomUUID()}`;
    const wsClient = new SimpleCentrifugoWsClient(scope.centrifugo!.wsUrl);
    const userChannel = scope.centrifugo!.userChannel('u1');
    const history = async () => {
      const response = await fetch(`${scope.centrifugo!.apiUrl}/history`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-api-key': scope.centrifugo!.apiKey },
        body: JSON.stringify({ channel: userChannel, limit: 10 }),
      });
      expect(response.status).toBe(200);
      const body = await response.json();
      expect(body.error).toBeUndefined();
      return body.result.publications ?? [];
    };

    try {
      // 1. MongoDB replica set transaction + secondary DB
      const mongoClient = new MongoClient(scope.mongo!.baseUri);
      await mongoClient.connect();
      try {
        const session = mongoClient.startSession();
        try {
          await session.withTransaction(async () => {
            await mongoClient
              .db(scope.mongo!.dbName)
              .collection('items')
              .insertOne({ _id: 'tx-1' as any, ok: true }, { session });
          });
        } finally {
          await session.endSession();
        }
        await mongoClient
          .db(secondaryDb)
          .collection('items')
          .insertOne({ _id: 'sec-1' as any });
        expect(secondaryUri).toContain(`/${secondaryDb}`);
      } finally {
        await mongoClient.close();
      }

      // 2. RabbitMQ vhost
      expect(
        await rmqVhostStatus(
          scope.rabbitmq!.managementUrl,
          scope.rabbitmq!.user,
          scope.rabbitmq!.password,
          scope.rabbitmq!.vhost,
        ),
      ).toBe(200);

      const rmqConn = await amqp.connect(scope.rabbitmq!.uri);
      try {
        const ch = await rmqConn.createChannel();
        await ch.assertQueue('isolated-q', { durable: false });
        ch.sendToQueue('isolated-q', Buffer.from('hello'));
        const msg = await ch.get('isolated-q', { noAck: true });
        expect(msg && msg.content.toString('utf8')).toBe('hello');
        await ch.close();
      } finally {
        await rmqConn.close();
      }

      // 3. Redis prefix isolation
      await withRedisConnection(scope.redis!.uri, 5000, async (cmd: any) => {
        await cmd(['SET', scope.redis!.key('k1'), 'v1']);
        await cmd(['SET', scope.redis!.key('k2'), 'v2']);
        await cmd(['SET', controlRedisKey, 'keep-me']);
      });

      // 4. Keycloak endpoint
      const kcRes = await fetch(
        `${scope.keycloak!.url}/realms/master/.well-known/openid-configuration`,
      );
      expect(kcRes.status).toBe(200);
      const kcDoc = (await kcRes.json()) as { issuer: string };
      expect(kcDoc.issuer).toContain('/realms/master');

      // 5. Centrifugo WS + user-limited channel + history cleanup
      const token = scope.centrifugo!.signClientToken('u1');
      const connectReply = await wsClient.cmd({ connect: { token } });
      expect(connectReply.error).toBeUndefined();
      const subReply = await wsClient.cmd({
        subscribe: { channel: userChannel },
      });
      expect(subReply.error).toBeUndefined();

      const pubRes = await fetch(`${scope.centrifugo!.apiUrl}/publish`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          'x-api-key': scope.centrifugo!.apiKey,
        },
        body: JSON.stringify({
          channel: userChannel,
          data: { hello: 'world' },
        }),
      });
      expect(pubRes.status).toBe(200);
      const pub = await wsClient.nextPub();
      expect(pub).toEqual({
        channel: userChannel,
        data: { hello: 'world' },
      });
      expect(await history()).toHaveLength(1);
    } finally {
      wsClient.close();
      await scope.cleanup();
    }

    // Verify all scoped state was cleaned up while control Redis key survived
    expect(await history()).toEqual([]);
    const verifyClient = new MongoClient(scope.mongo!.baseUri);
    await verifyClient.connect();
    try {
      const dbList = await verifyClient.db('admin').command({ listDatabases: 1 });
      const names = (dbList.databases as Array<{ name: string }>).map((d) => d.name);
      expect(names).not.toContain(scope.mongo!.dbName);
      expect(names).not.toContain(secondaryDb);
    } finally {
      await verifyClient.close();
    }

    expect(
      await rmqVhostStatus(
        scope.rabbitmq!.managementUrl,
        scope.rabbitmq!.user,
        scope.rabbitmq!.password,
        scope.rabbitmq!.vhost,
      ),
    ).toBe(404);

    await withRedisConnection(scope.redis!.uri, 5000, async (cmd: any) => {
      expect(await cmd(['GET', scope.redis!.key('k1')])).toBeNull();
      expect(await cmd(['GET', scope.redis!.key('k2')])).toBeNull();
      expect(await cmd(['GET', controlRedisKey])).toBe('keep-me');
      await cmd(['DEL', controlRedisKey]);
    });
  });

  it('isolates concurrent scopes and cleans up on callback failure', async () => {
    const [scopeA, scopeB] = await Promise.all([
      acquireTestInfra({
        project: 'jest-preset',
        suite: 'conc-a',
        services: ['mongo', 'rabbitmq', 'redis'],
        mode: 'shared',
      }),
      acquireTestInfra({
        project: 'jest-preset',
        suite: 'conc-b',
        services: ['mongo', 'rabbitmq', 'redis'],
        mode: 'shared',
      }),
    ]);

    expect(scopeA.scopeId).not.toBe(scopeB.scopeId);

    try {
      const clientA = new MongoClient(scopeA.mongo!.uri);
      const clientB = new MongoClient(scopeB.mongo!.uri);
      await Promise.all([clientA.connect(), clientB.connect()]);
      try {
        await clientA.db().collection('docs').insertOne({ owner: 'A' });
        await clientB.db().collection('docs').insertOne({ owner: 'B' });
      } finally {
        await Promise.all([clientA.close(), clientB.close()]);
      }

      const [rmqA, rmqB] = await Promise.all([
        amqp.connect(scopeA.rabbitmq!.uri),
        amqp.connect(scopeB.rabbitmq!.uri),
      ]);
      try {
        const [chA, chB] = await Promise.all([
          rmqA.createChannel(),
          rmqB.createChannel(),
        ]);
        await chA.assertQueue('same-name', { durable: false });
        await chB.assertQueue('same-name', { durable: false });
        chA.sendToQueue('same-name', Buffer.from('from-A'));
        chB.sendToQueue('same-name', Buffer.from('from-B'));
        await Promise.all([chA.close(), chB.close()]);
      } finally {
        await Promise.all([rmqA.close(), rmqB.close()]);
      }

      await withRedisConnection(scopeA.redis!.uri, 5000, async (cmd: any) => {
        await cmd(['SET', scopeA.redis!.key('item'), 'val-A']);
        await cmd(['SET', scopeB.redis!.key('item'), 'val-B']);
      });

      await scopeA.cleanup();

      // Verify scopeB data is completely intact
      const verifyB = new MongoClient(scopeB.mongo!.uri);
      await verifyB.connect();
      try {
        const docB = await verifyB.db().collection('docs').findOne({ owner: 'B' });
        expect(docB?.owner).toBe('B');
      } finally {
        await verifyB.close();
      }

      const rmqBVerify = await amqp.connect(scopeB.rabbitmq!.uri);
      try {
        const ch = await rmqBVerify.createChannel();
        const msg = await ch.get('same-name', { noAck: true });
        expect(msg && msg.content.toString('utf8')).toBe('from-B');
        await ch.close();
      } finally {
        await rmqBVerify.close();
      }

      await withRedisConnection(scopeB.redis!.uri, 5000, async (cmd: any) => {
        expect(await cmd(['GET', scopeB.redis!.key('item')])).toBe('val-B');
      });
    } finally {
      await scopeA.cleanup();
      await scopeB.cleanup();
    }

    // Failure cleanup via withTestInfra
    let leakedIds: {
      baseMongo: string;
      dbName: string;
      rmqMgmt: string;
      rmqUser: string;
      rmqPass: string;
      vhost: string;
      redisUri: string;
      redisKey: string;
    } | undefined;

    await expect(
      withTestInfra(
        {
          project: 'jest-preset',
          suite: 'fail-clean',
          services: ['mongo', 'rabbitmq', 'redis'],
          mode: 'shared',
        },
        async (scope: any) => {
          leakedIds = {
            baseMongo: scope.mongo.baseUri,
            dbName: scope.mongo.dbName,
            rmqMgmt: scope.rabbitmq.managementUrl,
            rmqUser: scope.rabbitmq.user,
            rmqPass: scope.rabbitmq.password,
            vhost: scope.rabbitmq.vhost,
            redisUri: scope.redis.uri,
            redisKey: scope.redis.key('fail-key'),
          };
          const mc = new MongoClient(scope.mongo.uri);
          await mc.connect();
          await mc.db().collection('tmp').insertOne({ x: 1 });
          await mc.close();
          await withRedisConnection(scope.redis.uri, 5000, (cmd: any) =>
            cmd(['SET', leakedIds!.redisKey, 'boom']),
          );
          throw new Error('simulated suite failure');
        },
      ),
    ).rejects.toThrow('simulated suite failure');

    expect(leakedIds).toBeDefined();
    const mcCheck = new MongoClient(leakedIds!.baseMongo);
    await mcCheck.connect();
    try {
      const dbList = await mcCheck.db('admin').command({ listDatabases: 1 });
      const names = (dbList.databases as Array<{ name: string }>).map((d) => d.name);
      expect(names).not.toContain(leakedIds!.dbName);
    } finally {
      await mcCheck.close();
    }
    expect(
      await rmqVhostStatus(
        leakedIds!.rmqMgmt,
        leakedIds!.rmqUser,
        leakedIds!.rmqPass,
        leakedIds!.vhost,
      ),
    ).toBe(404);
    await withRedisConnection(leakedIds!.redisUri, 5000, async (cmd: any) => {
      expect(await cmd(['GET', leakedIds!.redisKey])).toBeNull();
    });
  });

});

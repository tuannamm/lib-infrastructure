export {};
require('reflect-metadata');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { createServer } = require('node:net');
const { Controller, Module, UseGuards } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  MessagePattern,
  EventPattern,
  ClientProxyFactory,
  Transport,
  RpcException,
  Payload,
  Ctx,
} = require('@nestjs/microservices');
const { firstValueFrom } = require('rxjs');
const amqp = require('amqplib');
const {
  RabbitMQModule,
  RabbitMQService,
  startRabbitMQ,
  NonRetryableError,
  isNonRetryableError,
  AnyEvent,
  CommandPattern,
  UnroutableCommandError,
  isUnroutableCommandError,
  COMMAND_HEADER,
  COMMAND_VERSION_HEADER,
} = require('../src');
import { execFileSync } from 'node:child_process';

let uri: string;
let container: string | undefined;
const docker = (...args: string[]) => execFileSync('docker', args, { encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 15_000 }).trim();

beforeAll(async () => {
  // Each invocation gets a dedicated broker and a random loopback port.
  container = docker('run', '--detach', '--rm', '--name', `cm1-rabbitmq-${randomUUID()}`, '--label',
    `ao.session=${process.env.AO_SESSION_ID ?? 'local-jest'}`,
    '--env', 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit dead_letter_worker_publisher_confirm_timeout 1000',
    '--publish', '127.0.0.1::5672', 'rabbitmq:3.13-management');
  const mapped = docker('port', container, '5672/tcp').split(':').at(-1);
  uri = `amqp://127.0.0.1:${mapped}`;
  const deadline = Date.now() + 90_000;
  while (true) {
    try {
      const connection = await amqp.connect(uri, { timeout: 2_000 });
      await connection.close();
      break;
    } catch (error) {
      if (Date.now() >= deadline) throw new Error(`RabbitMQ did not become ready: ${error}`);
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }
}, 100_000);

afterAll(() => {
  if (container) docker('rm', '--force', container);
});

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
async function until(fn, ms = 6000) {
  const deadline = Date.now() + ms;
  while (Date.now() < deadline) {
    const result = await fn();
    if (result) return result;
    await delay(30);
  }
  throw new Error('Condition not reached before deadline');
}
async function freePort() {
  const server = createServer();
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
  const port = server.address().port;
  await new Promise((resolve) => server.close(resolve));
  return port;
}

test(
  'native event/RPC, DLQ, TCP coexistence, replicas, reconnect, deadlines and drain',
  async () => {
    const queue = `rabbitmq-test-${randomUUID()}`;
    const events = [];
    let releaseSlow;
    const slow = new Promise((resolve) => {
      releaseSlow = resolve;
    });
    class Handlers {
      echo(data) {
        return { value: data.value };
      }
      event(data) {
        events.push(data);
      }
      fail() {
        throw new RpcException({ code: 'EXPECTED_FAILURE' });
      }
      async slow() {
        events.push('slow-start');
        await slow;
        return 'finished';
      }
      guarded() {
        return 'must-not-run';
      }
      failEvent() {
        throw new RpcException('event failed');
      }
    }
    Controller()(Handlers);
    for (const [method, pattern, decorator] of [
      ['echo', 'test.echo', MessagePattern],
      ['event', 'test.event', EventPattern],
      ['fail', 'test.fail', MessagePattern],
      ['slow', 'test.slow', EventPattern],
      ['guarded', 'test.guarded', MessagePattern],
      ['failEvent', 'test.event-fail', EventPattern],
    ])
      decorator(pattern)(
        Handlers.prototype,
        method,
        Object.getOwnPropertyDescriptor(Handlers.prototype, method),
      );
    UseGuards({
      canActivate() {
        return false;
      },
    })(
      Handlers.prototype,
      'guarded',
      Object.getOwnPropertyDescriptor(Handlers.prototype, 'guarded'),
    );
    class App {}
    Module({
      imports: [
        RabbitMQModule.forRoot({
          uri,
          queue,
          startupTimeoutMs: 3000,
          timeoutMs: 1000,
          shutdownTimeoutMs: 1000,
        }),
      ],
      controllers: [Handlers],
    })(App);
    let app, replica, tcp, connection, channel;
    try {
      connection = await amqp.connect(uri);
      channel = await connection.createChannel();
      connection.on('error', () => {});
      channel.on('error', () => {});
      app = await NestFactory.create(App, {
        logger: false,
        abortOnError: false,
      });
      const port = await freePort();
      app.connectMicroservice({
        transport: Transport.TCP,
        options: { host: '127.0.0.1', port },
      });
      await app.init();
      await startRabbitMQ(app);
      await app.startAllMicroservices();
      const rabbit = app.get(RabbitMQService);
      assert.equal(rabbit.isReady, true);
      tcp = ClientProxyFactory.create({
        transport: Transport.TCP,
        options: { host: '127.0.0.1', port },
      });
      assert.deepEqual(
        await firstValueFrom(tcp.send('test.echo', { value: 'tcp' })),
        { value: 'tcp' },
      );
      assert.deepEqual(
        await rabbit.send(queue, 'test.echo', { value: 'rmq' }),
        { value: 'rmq' },
      );
      await rabbit.emit(queue, 'test.event', { id: 1 });
      await until(() => events.length === 1);
      assert.deepEqual(events[0], { id: 1 });
      await assert.rejects(
        rabbit.send(queue, 'test.fail', {}),
        (error) => error.code === 'EXPECTED_FAILURE',
      );
      const failure = await until(() =>
        channel.get(`${queue}.dlq`, { noAck: true }),
      );
      assert.equal(JSON.parse(failure.content).pattern, 'test.fail');
      await assert.rejects(rabbit.send(queue, 'test.guarded', {}));
      const denied = await until(() =>
        channel.get(`${queue}.dlq`, { noAck: true }),
      );
      assert.equal(JSON.parse(denied.content).pattern, 'test.guarded');
      await rabbit.emit(queue, 'test.unknown', {});
      await until(() => channel.get(`${queue}.dlq`, { noAck: true }));
      await rabbit.emit(queue, 'test.event-fail', {});
      const eventFailure = await until(() =>
        channel.get(`${queue}.dlq`, { noAck: true }),
      );
      assert.equal(JSON.parse(eventFailure.content).pattern, 'test.event-fail');

      // A durable destination without consumers forces the actual RPC response timeout.
      const idleQueue = `${queue}-idle`;
      try {
        await assert.rejects(
          rabbit.send(idleQueue, 'test.echo', {}, { timeoutMs: 100 }),
          (error) => error.name === 'TimeoutError',
        );
        assert.equal(rabbit.clients.has(idleQueue), false);
      } finally {
        await channel.deleteQueue(idleQueue);
        await channel.deleteQueue(`${idleQueue}.dlq`);
        await channel.deleteExchange(`${idleQueue}.dlx`);
      }

      replica = await NestFactory.create(App, {
        logger: false,
        abortOnError: false,
      });
      await replica.init();
      await startRabbitMQ(replica);
      for (let i = 0; i < 12; i++)
        await rabbit.emit(queue, 'test.event', { id: i + 2 });
      await until(() => events.length === 13);
      assert.equal(new Set(events.map((event) => event.id)).size, 13);
      assert.equal((await channel.checkQueue(queue)).consumerCount, 2);
      await replica.close();
      replica = undefined;

      // Closing the managed server connection simulates connection loss without restarting shared infrastructure.
      const managed = rabbit.server.unwrap();
      await managed.connection.close();
      await until(() => !rabbit.isReady);
      await until(() => rabbit.isReady);
      assert.deepEqual(
        await rabbit.send(queue, 'test.echo', { value: 'reconnected' }),
        { value: 'reconnected' },
      );
      await assert.rejects(
        rabbit.send(queue, 'test.no-handler', {}, { timeoutMs: 500 }),
      );
      await until(() => channel.get(`${queue}.dlq`, { noAck: true }));

      await rabbit.emit(queue, 'test.slow', {});
      await until(() => events.includes('slow-start'));
      let closed = false;
      const closing = app.close().then(() => {
        closed = true;
      });
      await delay(100);
      assert.equal(closed, false);
      releaseSlow();
      await closing;
      app = undefined;
      assert.equal((await channel.checkQueue(queue)).messageCount, 0);
    } finally {
      releaseSlow();
      await tcp?.close();
      await replica?.close();
      await app?.close();
      if (channel) {
        await channel.deleteQueue(queue);
        await channel.deleteQueue(`${queue}.dlq`);
        await channel.deleteExchange(`${queue}.dlx`);
        await channel.close();
      }
      await connection?.close();
    }
  },
  45000,
);

test(
  'unavailable broker fails startup within deadline and leaves no reconnect loop',
  async () => {
    const port = await freePort();
    class App {}
    Module({
      imports: [
        RabbitMQModule.forRoot({
          uri: `amqp://127.0.0.1:${port}`,
          queue: 'unavailable-test',
          startupTimeoutMs: 150,
        }),
      ],
    })(App);
    const app = await NestFactory.create(App, {
      logger: false,
      abortOnError: false,
    });
    await app.init();
    const started = Date.now();
    await assert.rejects(startRabbitMQ(app), /RabbitMQ startup failed/);
    assert.ok(Date.now() - started < 2000);
  },
  5000,
);

test('topic TTL tiers, safe exhaustion, real Nest non-retryable handling, custom DLQ and unchanged RPC', async () => {
  const tag = `exchange-test-${randomUUID()}`;
  const exchange = `${tag}.events`;
  const dlx = `${tag}.errors`;
  const attempts = new Map();
  const deliveryTimes = new Map();
  const deliveries = new Map();
  let rpcFailures = 0;
  const applications = [];
  const queues = [];
  let connection, channel, legacy;
  const makeEvent = (data = {}) => ({
    id: randomUUID(),
    type: 'task',
    action: 'assigned',
    source: 'w-task',
    occurredAt: new Date().toISOString(),
    correlationId: randomUUID(),
    actor: { type: 'system', id: 'w-task' },
    data,
  });
  async function worker(name, eventHandler, retryDelaysMs = [200, 400, 800]) {
    const queue = `${tag}.${name}`;
    queues.push(queue);
    class Handlers {
      assigned(event, context) {
        const key = `${name}:${event.id}`;
        const count = (attempts.get(key) ?? 0) + 1;
        attempts.set(key, count);
        deliveries.set(key, [...(deliveries.get(key) ?? []), context.getMessage()]);
        deliveryTimes.set(key, [...(deliveryTimes.get(key) ?? []), Date.now()]);
        if (event.data.nonRetryable)
          throw new NonRetryableError('password=private-nest-failure');
        if (event.data.wrappedError)
          throw new RpcException(
            new NonRetryableError('private-wrapped-error'),
          );
        if (event.data.wrappedNonRetryable)
          throw new RpcException({
            nonRetryable: true,
            reason: 'private-wrapped',
          });
        if (event.data.errorWithNonRetryableCause)
          throw new Error('private-outer-wrapper', {
            cause: new NonRetryableError('private-inner-cause'),
          });
        if (
          name !== 'b' &&
          (event.data.alwaysFail || count <= (event.data.failUntil ?? 0))
        ) {
          throw new RpcException('expected-event-failure');
        }
      }
      echo(data) {
        return { value: data.value };
      }
      fail() {
        rpcFailures++;
        throw new RpcException({ code: 'RPC_FAILURE' });
      }
    }
    Controller()(Handlers);
    Payload()(Handlers.prototype, 'assigned', 0);
    Ctx()(Handlers.prototype, 'assigned', 1);
    if (eventHandler)
      EventPattern('task.assigned')(
        Handlers.prototype,
        'assigned',
        Object.getOwnPropertyDescriptor(Handlers.prototype, 'assigned'),
      );
    MessagePattern('rpc.echo')(
      Handlers.prototype,
      'echo',
      Object.getOwnPropertyDescriptor(Handlers.prototype, 'echo'),
    );
    MessagePattern('rpc.fail')(
      Handlers.prototype,
      'fail',
      Object.getOwnPropertyDescriptor(Handlers.prototype, 'fail'),
    );
    class App {}
    Module({
      imports: [
        RabbitMQModule.forRoot({
          uri,
          queue,
          exchange,
          dlx,
          dlq: `${queue}.errors`,
          retryDelaysMs,
          startupTimeoutMs: 5000,
          timeoutMs: 2000,
        }),
      ],
      controllers: [Handlers],
    })(App);
    const app = await NestFactory.create(App, {
      logger: false,
      abortOnError: false,
    });
    applications.push(app);
    await app.init();
    await startRabbitMQ(app);
    return app.get(RabbitMQService);
  }
  try {
    connection = await amqp.connect(uri);
    channel = await connection.createChannel();
    connection.on('error', () => {});
    channel.on('error', () => {});
    const a = await worker('a', true);
    await worker('b', true);
    await worker('rpc-only', false);
    const noRetry = await worker('none', true, []);

    const failed = makeEvent({ alwaysFail: true });
    await a.publishEvent(failed);
    const failedA = await until(() =>
      channel.get(`${queues[0]}.errors`, { noAck: true }),
    );
    const failedDefault = await until(() =>
      channel.get(`${queues[3]}.errors`, { noAck: true }),
    );
    assert.equal(attempts.get(`a:${failed.id}`), 4);
    assert.equal(attempts.get(`b:${failed.id}`), 1);
    assert.equal(attempts.get(`none:${failed.id}`), 1);
    assert.deepEqual(JSON.parse(failedA.content).data, failed);
    assert.equal(
      failedA.properties.headers['x-failure-reason'],
      'attempts-exhausted',
    );
    assert.equal(
      failedA.properties.headers['x-original-routing-key'],
      'task.assigned',
    );
    const safeError = JSON.parse(failedA.properties.headers['x-error']);
    assert.deepEqual(Object.keys(safeError).sort(), [
      'category',
      'code',
      'fingerprint',
      'name',
    ]);
    assert.doesNotMatch(
      failedA.properties.headers['x-error'],
      /expected-event-failure/,
    );
    const times = deliveryTimes.get(`a:${failed.id}`);
    for (let tier = 0; tier < 3; tier++)
      assert.ok(times[tier + 1] - times[tier] >= [200, 400, 800][tier] - 30);
    const received = deliveries.get(`a:${failed.id}`);
    for (const [index, tier] of [200, 400, 800].entries()) {
      const delivery = received[index + 1];
      assert.equal(delivery.fields.exchange, '');
      assert.equal(delivery.fields.routingKey, queues[0]);
      assert.equal(delivery.properties.headers['x-retry-count'], index + 1);
      assert.equal(delivery.properties.headers['x-original-routing-key'], 'task.assigned');
      assert.ok(delivery.properties.headers['x-death'].some(death => death.queue === `${queues[0]}.retry.${tier}ms` && death.reason === 'expired'));
    }
    assert.equal(failedA.properties.headers['x-retry-count'], 3);
    assert.equal(failedA.properties.headers['x-origin-queue'], queues[0]);
    assert.equal(failedDefault.properties.headers['x-retry-count'], 0);
    assert.equal((await channel.checkQueue(queues[2])).messageCount, 0);
    assert.equal(
      await channel.get(`${queues[1]}.errors`, { noAck: true }),
      false,
    );

    const recovered = makeEvent({ failUntil: 2 });
    await a.publishEvent(recovered);
    await until(() => attempts.get(`a:${recovered.id}`) === 3);
    await until(() => attempts.get(`b:${recovered.id}`) === 1);
    assert.equal(
      await channel.get(`${queues[0]}.errors`, { noAck: true }),
      false,
    );

    for (const data of [
      { nonRetryable: true },
      { wrappedNonRetryable: true },
      { wrappedError: true },
      { errorWithNonRetryableCause: true },
    ]) {
      const terminal = makeEvent(data);
      await a.publishEvent(terminal);
      const dead = await until(() =>
        channel.get(`${queues[0]}.errors`, { noAck: true }),
      );
      assert.equal(attempts.get(`a:${terminal.id}`), 1);
      assert.equal(dead.properties.headers['x-retry-count'], 0);
      assert.equal(
        dead.properties.headers['x-failure-reason'],
        'non-retryable',
      );
      assert.doesNotMatch(
        dead.properties.headers['x-error'],
        /private|password/,
      );
      assert.equal(isNonRetryableError(new NonRetryableError('test')), true);
      assert.equal(dead.properties.headers['x-death'], undefined);
    }

    // Caller with old URI/queue-only config must not redeclare custom target arguments.
    legacy = new RabbitMQService(
      require('../src/lib/options').resolveRabbitMQOptions({
        uri,
        queue: `${tag}.legacy`,
        timeoutMs: 2000,
      }),
    );
    assert.deepEqual(
      await legacy.send(queues[0], 'rpc.echo', { value: 'legacy-to-custom' }),
      { value: 'legacy-to-custom' },
    );
    assert.deepEqual(
      await a.send(queues[1], 'rpc.echo', { value: 'custom-to-custom' }),
      { value: 'custom-to-custom' },
    );
    await assert.rejects(
      legacy.send(queues[0], 'rpc.fail', {}),
      (error) => error.code === 'RPC_FAILURE',
    );
    const rpcError = await until(() =>
      channel.get(`${queues[0]}.errors`, { noAck: true }),
    );
    assert.equal(JSON.parse(rpcError.content).pattern, 'rpc.fail');
    assert.equal(rpcFailures, 1); // TTL tiers must not retry RPC.

    // RPC-only handlers are not topic subscriptions, and mandatory returns surface.
    await assert.rejects(
      a.publishEvent({ ...makeEvent(), type: 'rpc', action: 'echo' }),
      /matching queue/,
    );

    const afterReturn = makeEvent();
    await a.publishEvent(afterReturn);
    await until(() => attempts.get(`b:${afterReturn.id}`) === 1);

    // Raw wire messages on the topic exchange are validated before dispatch.
    channel.publish(exchange, 'task.assigned', Buffer.from('malformed json'));
    const malformed = await until(() =>
      channel.get(`${queues[0]}.errors`, { noAck: true }),
    );
    assert.equal(malformed.content.toString(), 'malformed json');
    assert.equal(
      malformed.properties.headers['x-failure-reason'],
      'invalid-event',
    );
    assert.deepEqual(noRetry.options.retryDelaysMs, []);
    assert.equal(
      typeof JSON.parse(malformed.properties.headers['x-error']).fingerprint,
      'string',
    );
  } finally {
    await legacy?.onApplicationShutdown();
    for (const app of applications.reverse()) await app.close();
    if (channel) {
      for (const queue of queues) {
        await channel.deleteQueue(queue);
        await channel.deleteQueue(`${queue}.errors`);
        for (const tier of [200, 400, 800])
          await channel.deleteQueue(`${queue}.retry.${tier}ms`);
      }
      await channel.deleteExchange(exchange);
      await channel.deleteExchange(dlx);
      await channel.close();
    }
    await connection?.close();
  }
}, 45000);

test(
  'non-mandatory publish succeeds without bound queues and delivers x-event-version header to wildcard observer',
  async () => {
    const tag = `non-mandatory-${randomUUID()}`;
    const exchange = `${tag}.events`;
    const overrideExchange = `${tag}.override`;
    const observerQueue = `${tag}.observer`;
    let connection, channel, service;
    try {
      connection = await amqp.connect(uri);
      channel = await connection.createChannel();
      service = new RabbitMQService(
        require('../src/lib/options').resolveRabbitMQOptions({
          uri,
          queue: `${tag}.worker`,
          exchange,
          timeoutMs: 2000,
        }),
      );

      // Zero bound queues: non-mandatory publish must succeed with broker confirm.
      await service.publishEvent(
        {
          id: randomUUID(),
          type: 'task',
          action: 'completed',
          version: 2,
          source: 'w-resource-management',
          occurredAt: new Date().toISOString(),
          correlationId: randomUUID(),
          actor: { type: 'system', id: 'w-resource-management' },
          data: { taskId: 't-unbound' },
        },
        { mandatory: false },
      );

      // Exchange override auto-asserts the topic exchange and delivers x-event-version.
      await channel.assertExchange(overrideExchange, 'topic', { durable: true });
      await channel.assertQueue(observerQueue, { durable: true });
      await channel.bindQueue(observerQueue, overrideExchange, '#');

      const versioned = {
        id: randomUUID(),
        type: 'task',
        action: 'completed',
        version: 3,
        source: 'w-resource-management',
        occurredAt: new Date().toISOString(),
        correlationId: 'req-version-check',
        actor: { type: 'user', id: 'user-version-check' },
        data: { taskId: 't-versioned' },
      };
      await service.publishEvent(versioned, {
        exchange: overrideExchange,
        mandatory: false,
      });

      const delivered = await until(() =>
        channel.get(observerQueue, { noAck: true }),
      );
      assert.equal(delivered.fields.routingKey, 'task.completed');
      assert.equal(delivered.properties.headers['x-rmq-event'], 1);
      assert.equal(delivered.properties.headers['x-event-version'], 3);
      assert.equal(delivered.properties.messageId, versioned.id);
      assert.equal(delivered.properties.correlationId, 'req-version-check');
      assert.deepEqual(JSON.parse(delivered.content.toString()), {
        pattern: 'task.completed',
        data: versioned,
      });
    } finally {
      await service?.onApplicationShutdown();
      if (channel) {
        await channel.deleteQueue(observerQueue).catch(() => undefined);
        await channel.deleteExchange(exchange).catch(() => undefined);
        await channel.deleteExchange(overrideExchange).catch(() => undefined);
        await channel.close();
      }
      await connection?.close();
    }
  },
  30000,
);

test(
  'quorum retry tier retains expired messages while destination queue is absent and delivers once recreated',
  async () => {
    const { declareTopology, queueOptions, retryQueueName } = require('../src/lib/topology');
    const tag = `quorum-atlo-${randomUUID().slice(0, 8)}`;
    const queue = `${tag}.main`;
    const dlx = `${tag}.dlx`;
    const dlq = `${tag}.dlq`;
    const exchange = `${tag}.events`;
    const retryQueue = retryQueueName(queue, 200);
    let connection, channel;
    try {
      connection = await amqp.connect(uri);
      channel = await connection.createConfirmChannel();
      connection.on('error', () => {});
      channel.on('error', () => {});

      await declareTopology(channel, queue, {
        dlx,
        dlq,
        exchange,
        retryDelaysMs: [200],
      });

      // Delete destination queue completely so dead-letter routing has no route.
      await channel.deleteQueue(queue);

      channel.publish(
        '',
        retryQueue,
        Buffer.from(JSON.stringify({ id: tag, source: 'quorum-atlo' })),
        { persistent: true },
      );
      await channel.waitForConfirms();

      // Wait well past the 200ms TTL while destination is absent: unsafe classic
      // topology drops the message immediately; quorum at-least-once retains it.
      await delay(700);

      // Recreate destination queue: quorum at-least-once dead-letter worker
      // redelivers the retained message once routable.
      await channel.assertQueue(queue, queueOptions(queue, dlx));

      const delivered = await until(
        () => channel.get(queue, { noAck: true }),
        10_000,
      );
      assert.deepEqual(JSON.parse(delivered.content.toString()), {
        id: tag,
        source: 'quorum-atlo',
      });
      assert.ok(
        delivered.properties.headers['x-death'].some(
          (death) => death.queue === retryQueue && death.reason === 'expired',
        ),
      );
      assert.equal((await channel.checkQueue(retryQueue)).messageCount, 0);
    } finally {
      if (channel) {
        await channel.deleteQueue(retryQueue).catch(() => undefined);
        await channel.deleteQueue(queue).catch(() => undefined);
        await channel.deleteQueue(dlq).catch(() => undefined);
        await channel.deleteExchange(dlx).catch(() => undefined);
        await channel.close().catch(() => undefined);
      }
      await connection?.close().catch(() => undefined);
    }
  },
  20_000,
);

test(
  '@AnyEvent() catch-all receives manually bound extra keys, exact handler still wins, and errors use retry tiers and DLQ',
  async () => {
    const tag = `any-event-${randomUUID().slice(0, 8)}`;
    const exchange = `${tag}.events`;
    const queue = `${tag}.consumer`;
    const dlx = `${tag}.dlx`;
    const dlq = `${tag}.dlq`;
    const retryDelaysMs = [200, 400];
    const exactReceived = [];
    const anyReceived = [];
    const anyAttempts = new Map();
    const anyDeliveries = new Map();

    class CatchAllHandlers {
      onExact(envelope) {
        exactReceived.push(envelope);
      }
      onAny(envelope, context) {
        const count = (anyAttempts.get(envelope.id) ?? 0) + 1;
        anyAttempts.set(envelope.id, count);
        anyDeliveries.set(envelope.id, [
          ...(anyDeliveries.get(envelope.id) ?? []),
          context.getMessage(),
        ]);
        if (envelope.data?.failUntil && count <= envelope.data.failUntil) {
          throw new Error(`transient-catch-all-${count}`);
        }
        if (envelope.data?.alwaysFail) {
          throw new Error('permanent-catch-all-failure');
        }
        if (envelope.data?.nonRetryable) {
          throw new NonRetryableError('catch-all-non-retryable');
        }
        anyReceived.push(envelope);
      }
    }
    Controller()(CatchAllHandlers);
    EventPattern('task.assigned')(
      CatchAllHandlers.prototype,
      'onExact',
      Object.getOwnPropertyDescriptor(CatchAllHandlers.prototype, 'onExact'),
    );
    Payload()(CatchAllHandlers.prototype, 'onExact', 0);
    AnyEvent()(
      CatchAllHandlers.prototype,
      'onAny',
      Object.getOwnPropertyDescriptor(CatchAllHandlers.prototype, 'onAny'),
    );
    Payload()(CatchAllHandlers.prototype, 'onAny', 0);
    Ctx()(CatchAllHandlers.prototype, 'onAny', 1);

    class CatchAllApp {}
    Module({
      imports: [
        RabbitMQModule.forRoot({
          uri,
          queue,
          exchange,
          dlx,
          dlq,
          retryDelaysMs,
          startupTimeoutMs: 5000,
          timeoutMs: 2000,
        }),
      ],
      controllers: [CatchAllHandlers],
    })(CatchAllApp);

    let connection, channel, app;
    try {
      connection = await amqp.connect(uri);
      channel = await connection.createChannel();
      connection.on('error', () => {});
      channel.on('error', () => {});

      app = await NestFactory.create(CatchAllApp, {
        logger: false,
        abortOnError: false,
      });
      await app.init();
      await startRabbitMQ(app);
      const rabbit = app.get(RabbitMQService);

      const makeEvt = (type, action, data = {}, extra = {}) => ({
        id: randomUUID(),
        type,
        action,
        version: 1,
        source: 'w-producer',
        occurredAt: new Date().toISOString(),
        correlationId: randomUUID(),
        actor: { type: 'user', id: 'user-42' },
        data,
        ...extra,
      });

      // 1. No auto-binding for @AnyEvent(): unbound extra key fails mandatory publish
      await assert.rejects(
        rabbit.publishEvent(makeEvt('project', 'archived', { id: 'p-0' })),
        /matching queue/,
      );

      // 2. Manual bindQueue of an extra routing key -> reaches catch-all
      await channel.bindQueue(queue, exchange, 'project.archived');
      const archived = makeEvt(
        'project',
        'archived',
        { projectId: 'p-1' },
        {
          activity: {
            target: { type: 'project', id: 'p-1', label: 'Apollo' },
          },
        },
      );
      await rabbit.publishEvent(archived);
      await until(() => anyReceived.some((e) => e.id === archived.id));
      assert.deepEqual(
        anyReceived.find((e) => e.id === archived.id),
        archived,
      );

      // 3. Exact handler still wins over @AnyEvent()
      const assigned = makeEvt('task', 'assigned', { taskId: 't-1' });
      await rabbit.publishEvent(assigned);
      await until(() => exactReceived.some((e) => e.id === assigned.id));
      assert.equal(
        anyReceived.some((e) => e.id === assigned.id),
        false,
      );

      // 4. Catch-all transient error -> retry tiers (200ms, 400ms) -> succeeds on 3rd attempt
      const recovering = makeEvt('project', 'archived', { failUntil: 2 });
      await rabbit.publishEvent(recovering);
      await until(() => anyReceived.some((e) => e.id === recovering.id), 10_000);
      assert.equal(anyAttempts.get(recovering.id), 3);
      const retryMsgs = anyDeliveries.get(recovering.id);
      assert.equal(retryMsgs[1].properties.headers['x-retry-count'], 1);
      assert.equal(
        retryMsgs[1].properties.headers['x-original-routing-key'],
        'project.archived',
      );
      assert.equal(retryMsgs[2].properties.headers['x-retry-count'], 2);

      // 5. Catch-all persistent error -> exhausts retry tiers -> DLQ
      const exhausted = makeEvt('project', 'archived', { alwaysFail: true });
      await rabbit.publishEvent(exhausted);
      const deadExhausted = await until(
        () => channel.get(dlq, { noAck: true }),
        10_000,
      );
      assert.equal(anyAttempts.get(exhausted.id), 3);
      assert.equal(
        deadExhausted.properties.headers['x-failure-reason'],
        'attempts-exhausted',
      );
      assert.equal(deadExhausted.properties.headers['x-retry-count'], 2);
      assert.equal(
        deadExhausted.properties.headers['x-original-routing-key'],
        'project.archived',
      );

      // 6. Catch-all NonRetryableError -> immediate DLQ without retry
      const nonRetryable = makeEvt('project', 'archived', {
        nonRetryable: true,
      });
      await rabbit.publishEvent(nonRetryable);
      const deadNr = await until(
        () => channel.get(dlq, { noAck: true }),
        10_000,
      );
      assert.equal(anyAttempts.get(nonRetryable.id), 1);
      assert.equal(
        deadNr.properties.headers['x-failure-reason'],
        'non-retryable',
      );
      assert.equal(deadNr.properties.headers['x-retry-count'], 0);
    } finally {
      await app?.close();
      if (channel) {
        await channel.deleteQueue(queue).catch(() => undefined);
        await channel.deleteQueue(dlq).catch(() => undefined);
        for (const delayMs of retryDelaysMs) {
          await channel
            .deleteQueue(`${queue}.retry.${delayMs}ms`)
            .catch(() => undefined);
        }
        await channel.deleteExchange(dlx).catch(() => undefined);
        await channel.deleteExchange(exchange).catch(() => undefined);
        await channel.close().catch(() => undefined);
      }
      await connection?.close().catch(() => undefined);
    }
  },
  30_000,
);

test(
  'publishCommand enforces mandatory + basic.return -> UnroutableCommandError (even on confirm) and correlates concurrent publishes',
  async () => {
    const tag = `cmd-pub-${randomUUID().slice(0, 8)}`;
    const existingQueue = `${tag}.existing`;
    const overrideQueue = `${tag}.override`;
    const missingQueue = `${tag}.missing`;
    const makeCmd = (target, data = {}) => ({
      id: randomUUID(),
      pattern: 'approval.create_request',
      version: 2,
      source: 'w-resource-management',
      target,
      occurredAt: new Date().toISOString(),
      correlationId: randomUUID(),
      actor: { type: 'user', id: 'user-cmd-1' },
      data,
    });

    let connection, channel, service;
    try {
      connection = await amqp.connect(uri);
      channel = await connection.createChannel();
      connection.on('error', () => {});
      channel.on('error', () => {});

      await channel.assertQueue(existingQueue, { durable: true });
      await channel.assertQueue(overrideQueue, { durable: true });

      // Publisher with no RABBITMQ_EXCHANGE configured must still publish commands.
      service = new RabbitMQService(
        require('../src/lib/options').resolveRabbitMQOptions({
          uri,
          queue: `${tag}.sender`,
          timeoutMs: 3000,
        }),
      );

      // 1. Missing queue -> basic.return + confirm -> UnroutableCommandError
      const missingCmd = makeCmd(missingQueue, { step: 'missing' });
      await assert.rejects(service.publishCommand(missingCmd), (error) => {
        assert.ok(error instanceof UnroutableCommandError);
        assert.equal(isUnroutableCommandError(error), true);
        assert.equal(error.code, 'UNROUTABLE');
        assert.equal(error.queue, missingQueue);
        assert.equal(error.pattern, 'approval.create_request');
        assert.equal(error.commandId, missingCmd.id);
        assert.equal(error.replyCode, 312);
        assert.equal(error.replyText, 'NO_ROUTE');
        return true;
      });

      // 2. Existing queue -> succeeds with persistent wire format & required headers
      const okCmd = makeCmd(existingQueue, { step: 'ok' });
      await service.publishCommand(okCmd);
      const delivered = await until(() =>
        channel.get(existingQueue, { noAck: true }),
      );
      assert.equal(delivered.fields.exchange, '');
      assert.equal(delivered.fields.routingKey, existingQueue);
      assert.equal(delivered.properties.deliveryMode, 2);
      assert.equal(delivered.properties.contentType, 'application/json');
      assert.equal(delivered.properties.messageId, okCmd.id);
      assert.equal(delivered.properties.correlationId, okCmd.correlationId);
      assert.equal(delivered.properties.headers[COMMAND_HEADER], 1);
      assert.equal(delivered.properties.headers[COMMAND_VERSION_HEADER], 2);
      assert.deepEqual(JSON.parse(delivered.content.toString()), {
        pattern: 'approval.create_request',
        data: okCmd,
      });

      // 3. Queue override option routes to overridden queue while preserving target in envelope
      const overrideCmd = makeCmd('logical-target', { step: 'override' });
      await service.publishCommand(overrideCmd, { queue: overrideQueue });
      const deliveredOverride = await until(() =>
        channel.get(overrideQueue, { noAck: true }),
      );
      assert.equal(deliveredOverride.fields.routingKey, overrideQueue);
      assert.equal(
        JSON.parse(deliveredOverride.content.toString()).data.target,
        'logical-target',
      );

      // 4. Concurrent mixed publishes correlate basic.return to exact failing calls without affecting routable calls
      const missingBatch = Array.from({ length: 5 }, (_, i) =>
        makeCmd(missingQueue, { idx: i }),
      );
      const existingBatch = Array.from({ length: 5 }, (_, i) =>
        makeCmd(existingQueue, { idx: i }),
      );
      const mixedResults = await Promise.allSettled([
        ...missingBatch.map((cmd) => service.publishCommand(cmd)),
        ...existingBatch.map((cmd) => service.publishCommand(cmd)),
      ]);

      for (let i = 0; i < missingBatch.length; i++) {
        const res = mixedResults[i];
        assert.equal(res.status, 'rejected');
        assert.ok(res.reason instanceof UnroutableCommandError);
        assert.equal(res.reason.commandId, missingBatch[i].id);
        assert.equal(res.reason.queue, missingQueue);
      }
      for (let i = 0; i < existingBatch.length; i++) {
        assert.equal(mixedResults[missingBatch.length + i].status, 'fulfilled');
      }

      const receivedIds = new Set();
      await until(async () => {
        let msg;
        while ((msg = await channel.get(existingQueue, { noAck: true }))) {
          receivedIds.add(JSON.parse(msg.content.toString()).data.id);
        }
        return receivedIds.size === existingBatch.length;
      });
      for (const cmd of existingBatch) {
        assert.equal(receivedIds.has(cmd.id), true);
      }
    } finally {
      await service?.onApplicationShutdown();
      if (channel) {
        await channel.deleteQueue(existingQueue).catch(() => undefined);
        await channel.deleteQueue(overrideQueue).catch(() => undefined);
        await channel.close().catch(() => undefined);
      }
      await connection?.close().catch(() => undefined);
    }
  },
  30_000,
);

test(
  'command consumer supports TTL retry tiers, DLQ invalid-command/non-retryable/exhausted, isolates @AnyEvent and # observer, and works without exchange',
  async () => {
    const tag = `cmd-srv-${randomUUID().slice(0, 8)}`;
    const exchange = `${tag}.events`;
    const observerQueue = `${tag}.observer`;
    const queue = `${tag}.approval`;
    const dlx = `${tag}.dlx`;
    const dlq = `${tag}.dlq`;
    const retryDelaysMs = [200, 400];

    const handled = [];
    const anyReceived = [];
    const attempts = new Map();
    const deliveries = new Map();
    const deliveryTimes = new Map();

    class CommandHandlers {
      createRequest(cmd, context) {
        const count = (attempts.get(cmd.id) ?? 0) + 1;
        attempts.set(cmd.id, count);
        deliveries.set(cmd.id, [
          ...(deliveries.get(cmd.id) ?? []),
          context.getMessage(),
        ]);
        deliveryTimes.set(cmd.id, [
          ...(deliveryTimes.get(cmd.id) ?? []),
          Date.now(),
        ]);
        if (cmd.data?.nonRetryable) {
          throw new NonRetryableError('invalid-command-data');
        }
        if (cmd.data?.wrappedNonRetryable) {
          throw new RpcException(new NonRetryableError('wrapped-invalid-data'));
        }
        if (cmd.data?.alwaysFail || count <= (cmd.data?.failUntil ?? 0)) {
          throw new Error(`transient-cmd-failure-${count}`);
        }
        handled.push(cmd);
      }
      onAny(evt) {
        anyReceived.push(evt);
      }
    }
    Controller()(CommandHandlers);
    CommandPattern('approval.create_request')(
      CommandHandlers.prototype,
      'createRequest',
      Object.getOwnPropertyDescriptor(
        CommandHandlers.prototype,
        'createRequest',
      ),
    );
    Payload()(CommandHandlers.prototype, 'createRequest', 0);
    Ctx()(CommandHandlers.prototype, 'createRequest', 1);
    AnyEvent()(
      CommandHandlers.prototype,
      'onAny',
      Object.getOwnPropertyDescriptor(CommandHandlers.prototype, 'onAny'),
    );
    Payload()(CommandHandlers.prototype, 'onAny', 0);

    class CommandApp {}
    Module({
      imports: [
        RabbitMQModule.forRoot({
          uri,
          queue,
          exchange,
          dlx,
          dlq,
          retryDelaysMs,
          startupTimeoutMs: 5000,
          timeoutMs: 2000,
        }),
      ],
      controllers: [CommandHandlers],
    })(CommandApp);

    // Second app: queue-only command consumer without RABBITMQ_EXCHANGE
    const noExQueue = `${tag}.cmd-only`;
    const noExAttempts = new Map();
    const noExHandled = [];
    class QueueOnlyHandlers {
      issue(cmd) {
        const count = (noExAttempts.get(cmd.id) ?? 0) + 1;
        noExAttempts.set(cmd.id, count);
        if (cmd.data?.nonRetryable) {
          throw new NonRetryableError('no-exchange-nr');
        }
        if (count <= (cmd.data?.failUntil ?? 0)) {
          throw new Error('no-exchange-transient');
        }
        noExHandled.push(cmd);
      }
    }
    Controller()(QueueOnlyHandlers);
    CommandPattern('invoice.issue')(
      QueueOnlyHandlers.prototype,
      'issue',
      Object.getOwnPropertyDescriptor(QueueOnlyHandlers.prototype, 'issue'),
    );
    Payload()(QueueOnlyHandlers.prototype, 'issue', 0);

    class QueueOnlyApp {}
    Module({
      imports: [
        RabbitMQModule.forRoot({
          uri,
          queue: noExQueue,
          retryDelaysMs: [200],
          startupTimeoutMs: 5000,
          timeoutMs: 2000,
        }),
      ],
      controllers: [QueueOnlyHandlers],
    })(QueueOnlyApp);

    const makeCmd = (target, pattern, data = {}) => ({
      id: randomUUID(),
      pattern,
      version: 1,
      source: 'w-resource-management',
      target,
      occurredAt: new Date().toISOString(),
      correlationId: randomUUID(),
      actor: { type: 'user', id: 'u-99' },
      data,
    });

    let connection, channel, app, queueOnlyApp;
    try {
      connection = await amqp.connect(uri);
      channel = await connection.createChannel();
      connection.on('error', () => {});
      channel.on('error', () => {});

      app = await NestFactory.create(CommandApp, {
        logger: false,
        abortOnError: false,
      });
      await app.init();
      await startRabbitMQ(app);
      const rabbit = app.get(RabbitMQService);

      // Bind a wildcard '#' observer on topic exchange to prove commands never leak there.
      await channel.assertQueue(observerQueue, { durable: true });
      await channel.bindQueue(observerQueue, exchange, '#');

      // 1. Happy path command delivery
      const okCmd = makeCmd(queue, 'approval.create_request', {
        subjectId: 'ts-1',
      });
      await rabbit.publishCommand(okCmd);
      await until(() => handled.some((c) => c.id === okCmd.id));
      assert.deepEqual(
        handled.find((c) => c.id === okCmd.id),
        okCmd,
      );

      // 2. Transient command failures -> TTL retry tiers (200ms, 400ms) -> succeeds on 3rd attempt
      const recovering = makeCmd(queue, 'approval.create_request', {
        failUntil: 2,
      });
      await rabbit.publishCommand(recovering);
      await until(() => handled.some((c) => c.id === recovering.id), 10_000);
      assert.equal(attempts.get(recovering.id), 3);
      const retryDeliveries = deliveries.get(recovering.id);
      const times = deliveryTimes.get(recovering.id);
      assert.ok(times[1] - times[0] >= 170);
      assert.ok(times[2] - times[1] >= 370);
      assert.equal(retryDeliveries[1].fields.exchange, '');
      assert.equal(retryDeliveries[1].fields.routingKey, queue);
      assert.equal(retryDeliveries[1].properties.headers[COMMAND_HEADER], 1);
      assert.equal(retryDeliveries[1].properties.headers['x-retry-count'], 1);
      assert.equal(
        retryDeliveries[1].properties.headers['x-origin-queue'],
        queue,
      );
      assert.ok(
        retryDeliveries[1].properties.headers['x-death'].some(
          (d) => d.queue === `${queue}.retry.200ms` && d.reason === 'expired',
        ),
      );
      assert.equal(retryDeliveries[2].properties.headers['x-retry-count'], 2);
      assert.ok(
        retryDeliveries[2].properties.headers['x-death'].some(
          (d) => d.queue === `${queue}.retry.400ms` && d.reason === 'expired',
        ),
      );
      assert.equal(await channel.get(dlq, { noAck: true }), false);

      // 3. Permanent failure -> exhausts retry tiers -> DLQ attempts-exhausted
      const exhausted = makeCmd(queue, 'approval.create_request', {
        alwaysFail: true,
      });
      await rabbit.publishCommand(exhausted);
      const deadExhausted = await until(
        () => channel.get(dlq, { noAck: true }),
        10_000,
      );
      assert.equal(attempts.get(exhausted.id), 3);
      assert.equal(
        deadExhausted.properties.headers['x-failure-reason'],
        'attempts-exhausted',
      );
      assert.equal(deadExhausted.properties.headers['x-retry-count'], 2);
      assert.equal(deadExhausted.properties.headers[COMMAND_HEADER], 1);

      // 4. NonRetryableError (direct & RpcException-wrapped) -> DLQ non-retryable immediately
      for (const data of [{ nonRetryable: true }, { wrappedNonRetryable: true }]) {
        const nr = makeCmd(queue, 'approval.create_request', data);
        await rabbit.publishCommand(nr);
        const deadNr = await until(
          () => channel.get(dlq, { noAck: true }),
          10_000,
        );
        assert.equal(attempts.get(nr.id), 1);
        assert.equal(deadNr.properties.headers['x-retry-count'], 0);
        assert.equal(
          deadNr.properties.headers['x-failure-reason'],
          'non-retryable',
        );
        assert.equal(deadNr.properties.headers['x-death'], undefined);
      }

      // 5. Unregistered command pattern -> DLQ invalid-command immediately, NEVER @AnyEvent
      const unregistered = makeCmd(queue, 'approval.not_registered', {});
      await rabbit.publishCommand(unregistered);
      const deadInvalid = await until(
        () => channel.get(dlq, { noAck: true }),
        10_000,
      );
      assert.equal(
        deadInvalid.properties.headers['x-failure-reason'],
        'invalid-command',
      );
      assert.equal(deadInvalid.properties.headers[COMMAND_HEADER], 1);
      assert.equal(anyReceived.length, 0);
      assert.equal(await channel.get(observerQueue, { noAck: true }), false);

      // 6. Queue-only command consumer (no RABBITMQ_EXCHANGE) supports retry tier & NonRetryableError
      queueOnlyApp = await NestFactory.create(QueueOnlyApp, {
        logger: false,
        abortOnError: false,
      });
      await queueOnlyApp.init();
      await startRabbitMQ(queueOnlyApp);

      const noExCmd = makeCmd(noExQueue, 'invoice.issue', { failUntil: 1 });
      await rabbit.publishCommand(noExCmd);
      await until(() => noExHandled.some((c) => c.id === noExCmd.id), 10_000);
      assert.equal(noExAttempts.get(noExCmd.id), 2);

      const noExNr = makeCmd(noExQueue, 'invoice.issue', {
        nonRetryable: true,
      });
      await rabbit.publishCommand(noExNr);
      const deadNoEx = await until(
        () => channel.get(`${noExQueue}.dlq`, { noAck: true }),
        10_000,
      );
      assert.equal(noExAttempts.get(noExNr.id), 1);
      assert.equal(
        deadNoEx.properties.headers['x-failure-reason'],
        'non-retryable',
      );
    } finally {
      await queueOnlyApp?.close();
      await app?.close();
      if (channel) {
        await channel.deleteQueue(observerQueue).catch(() => undefined);
        await channel.deleteQueue(queue).catch(() => undefined);
        await channel.deleteQueue(dlq).catch(() => undefined);
        for (const delayMs of retryDelaysMs) {
          await channel
            .deleteQueue(`${queue}.retry.${delayMs}ms`)
            .catch(() => undefined);
        }
        await channel.deleteExchange(dlx).catch(() => undefined);
        await channel.deleteExchange(exchange).catch(() => undefined);
        await channel.deleteQueue(noExQueue).catch(() => undefined);
        await channel.deleteQueue(`${noExQueue}.dlq`).catch(() => undefined);
        await channel
          .deleteQueue(`${noExQueue}.retry.200ms`)
          .catch(() => undefined);
        await channel
          .deleteExchange(`${noExQueue}.dlx`)
          .catch(() => undefined);
        await channel.close().catch(() => undefined);
      }
      await connection?.close().catch(() => undefined);
    }
  },
  30_000,
);

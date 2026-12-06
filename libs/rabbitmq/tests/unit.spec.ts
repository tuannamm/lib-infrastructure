export {};
require('reflect-metadata');
const assert = require('node:assert/strict');
const { EventEmitter } = require('node:events');
const { lastValueFrom, of, throwError, Subject } = require('rxjs');
const { RmqContext } = require('@nestjs/microservices');
const { resolveRabbitMQOptions } = require('../src/lib/options');
const { RabbitMQServer } = require('../src/lib/server');
const {
  RabbitMQModule,
  RabbitMQService,
  NonRetryableError,
  isNonRetryableError,
} = require('../src');
const { toSafeErrorSummary } = require('@lib-infrastructure/core');
const { declareTopology } = require('../src/lib/topology');
const { formatRabbitMQLog, RabbitMQLogger } = require('../src/lib/safe-logger');
const config = () =>
  resolveRabbitMQOptions({
    uri: 'amqp://localhost',
    queue: 'unit-test',
    shutdownTimeoutMs: 20,
  });

test('logs structured allowlist summaries via toSafeErrorSummary without leaking messages, multiline JSON, passwords, or cause text', () => {
  const error = Object.assign(new Error('getaddrinfo ENOTFOUND pm-rabbitmq'), {
    code: 'ENOTFOUND',
    syscall: 'getaddrinfo',
    hostname: 'pm-rabbitmq',
  });
  const wrapped = {
    err: error,
    url: 'amqp://private:secret@broker',
    password: 'never-log-this',
  };
  wrapped.cause = wrapped;
  const parsedWrapped = JSON.parse(formatRabbitMQLog(wrapped));
  assert.equal(parsedWrapped.name, 'Error');
  assert.equal(parsedWrapped.code, 'ENOTFOUND');
  assert.equal(parsedWrapped.category, 'broker_unavailable');
  assert.match(parsedWrapped.fingerprint, /^[0-9a-f]{16}$/);
  assert.equal(Object.hasOwn(parsedWrapped, 'message'), false);
  assert.doesNotMatch(
    JSON.stringify(parsedWrapped),
    /private|secret|never-log-this|pm-rabbitmq/,
  );

  // EV4 fixtures on RabbitMQLogger (warn & error): multiline JSON, passwords, cause text, identifier-shaped secrets
  const logger = new RabbitMQLogger('RabbitMQPublisher');
  const captured = [];
  const baseProto = Object.getPrototypeOf(RabbitMQLogger.prototype);
  const origError = baseProto.error;
  const origWarn = baseProto.warn;
  baseProto.error = function (msg) {
    captured.push(String(msg));
  };
  baseProto.warn = function (msg) {
    captured.push(String(msg));
  };
  try {
    const ev4Fixtures = [
      Object.assign(
        new Error(
          '{"password":\n"ev4-nl-secret"}\n' +
            'https://x.local/h?%70assword=ev4-urlenc-secret\n' +
            'Cookie: sid=ev4-cookie-1; rm=ev4-cookie-2\n' +
            'Authorization: Digest username="u", response="ev4-digest-resp"\n' +
            '{"session": {"a": "ev4-sess-a", "b": "ev4-sess-b"}}\n' +
            'Authorization: Basic\r\n ZXZ0ZXN0OmZha2U=\n' +
            '{"password":"JsonPwd\\"ev4-escaped-tail"} bearer=ev4-token alice@example.com',
        ),
        {
          name: 'ev4_private_note',
          code: 's7pass',
          cause: new Error('cause_secret=ev4-cause-password'),
        },
      ),
      '{"password":\n"ev4-raw-string-secret"}',
    ];

    logger.error('RabbitMQ publisher channel error', ev4Fixtures[0]);
    logger.warn('RabbitMQ publisher disconnected', { err: ev4Fixtures[0] });
    logger.error(ev4Fixtures[1]);
    logger.warn('Shutdown deadline reached');

    assert.equal(captured.length, 4);
    const first = JSON.parse(captured[0]);
    assert.equal(first.event, 'RabbitMQ publisher channel error');
    assert.equal(first.name, 'Error');
    assert.equal(first.code, 'UNKNOWN');
    assert.equal(Object.hasOwn(first, 'message'), false);

    const second = JSON.parse(captured[1]);
    assert.equal(second.event, 'RabbitMQ publisher disconnected');
    assert.equal(second.name, 'Error');
    assert.equal(second.code, 'UNKNOWN');

    const third = JSON.parse(captured[2]);
    assert.equal(third.name, 'Error');
    assert.equal(third.code, 'UNKNOWN');

    const fourth = JSON.parse(captured[3]);
    assert.equal(fourth.event, 'Shutdown deadline reached');

    const allLogs = captured.join('\n');
    for (const secret of [
      'ev4-nl-secret',
      'ev4-urlenc-secret',
      'ev4-cookie-1',
      'ev4-cookie-2',
      'ev4-digest-resp',
      'ev4-sess-a',
      'ev4-sess-b',
      'ZXZ0ZXN0OmZha2U=',
      'JsonPwd',
      'ev4-escaped-tail',
      'ev4-token',
      'alice@example.com',
      'ev4_private_note',
      's7pass',
      'ev4-cause-password',
      'ev4-raw-string-secret',
    ]) {
      assert.equal(
        allLogs.includes(secret),
        false,
        `Expected secret "${secret}" to be absent from RabbitMQLogger output`,
      );
    }
  } finally {
    baseProto.error = origError;
    baseProto.warn = origWarn;
  }
});

test('resolves env at provider initialization; explicit options win; errors never reveal URI secrets', () => {
  assert.equal(
    resolveRabbitMQOptions(
      {},
      { RABBITMQ_URI: 'amqp://localhost', RABBITMQ_QUEUE: 'env' },
    ).queue,
    'env',
  );
  assert.equal(
    resolveRabbitMQOptions(
      { queue: 'explicit' },
      { RABBITMQ_URI: 'amqps://localhost', RABBITMQ_QUEUE: 'env' },
    ).queue,
    'explicit',
  );
  for (const options of [
    { uri: 'secret-value' },
    { queue: '' },
    { queue: 'amq.reserved' },
    { prefetch: 0 },
    { timeoutMs: -1 },
  ]) {
    assert.throws(
      () => resolveRabbitMQOptions({ ...config(), ...options }),
      (error) => !error.message.includes('secret-value'),
    );
  }
  assert.throws(() => resolveRabbitMQOptions({}, {}), /RABBITMQ_URI/);
  const module = RabbitMQModule.forRoot();
  assert.equal(typeof module.providers[0].useFactory, 'function');
});

test('async config injects dependencies and resolves returned options', async () => {
  const token = Symbol();
  const module = RabbitMQModule.forRootAsync({
    inject: [token],
    useFactory: async (queue) => ({ uri: 'amqp://localhost', queue }),
  });
  assert.deepEqual(module.providers[0].inject, [token]);
  assert.equal(
    (await module.providers[0].useFactory('injected')).queue,
    'injected',
  );
});

function fixture() {
  const server = new RabbitMQServer(config());
  const channel = new EventEmitter();
  const calls = [];
  channel.ack = () => calls.push('ack');
  channel.nack = (_message, all, requeue) => calls.push(['nack', all, requeue]);
  const context = new RmqContext([{}, channel, 'work']);
  return { server, channel, calls, context };
}

test('ack only on completed Observable, not on first value; no double settlement', async () => {
  const { server, calls, context } = fixture();
  const stream = new Subject();
  server.addHandler('work', async () => stream);
  const handler = server.getHandlerByPattern('work');
  const pending = lastValueFrom(await handler({}, context));
  await new Promise((resolve) => setImmediate(resolve));
  stream.next('value');
  assert.deepEqual(calls, []);
  stream.complete();
  await pending;
  assert.deepEqual(calls, ['ack']);
  await lastValueFrom(await handler({}, context), { defaultValue: undefined });
  assert.deepEqual(calls, ['ack']);
});

test('sync exceptions, rejected promises and filtered Observable errors nack without requeue', async () => {
  for (const callback of [
    () => {
      throw new Error('sync');
    },
    async () => {
      throw new Error('async');
    },
    async () => throwError(() => ({ code: 'FILTERED_ERROR' })),
  ]) {
    const { server, calls, context } = fixture();
    server.addHandler('work', callback);
    await assert.rejects(
      lastValueFrom(await server.getHandlerByPattern('work')({}, context)),
    );
    assert.deepEqual(calls, [['nack', false, false]]);
  }
});

test('closed delivery channel is never acked, even if a new channel exists', async () => {
  const { server, calls, context, channel } = fixture();
  server.closedChannels.add(channel);
  server.addHandler('work', async () => of('ok'));
  await lastValueFrom(await server.getHandlerByPattern('work')({}, context));
  assert.deepEqual(calls, []);
});

test('drain waits for active work and obeys the shutdown deadline', async () => {
  const { server, context } = fixture();
  const stream = new Subject();
  server.addHandler('work', async () => stream);
  const pending = lastValueFrom(
    await server.getHandlerByPattern('work')({}, context),
  );
  let drained = false;
  const drain = server.drain().then(() => {
    drained = true;
  });
  await new Promise((resolve) => setTimeout(resolve, 5));
  assert.equal(drained, false);
  stream.next('done');
  stream.complete();
  await pending;
  await drain;
  assert.equal(drained, true);
});

test('caches clients by target queue and releases them on shutdown', async () => {
  const service = new RabbitMQService(config());
  const a = service.client('target-a');
  assert.equal(service.client('target-a'), a);
  assert.notEqual(service.client('target-b'), a);
  await service.beforeApplicationShutdown();
  await assert.rejects(service.send('target-a', 'work', {}), /shutting down/);
  await service.onApplicationShutdown();
  assert.equal(service.clients.size, 0);
});

test('drain returns at its deadline when a handler has not finished', async () => {
  const { server, context } = fixture();
  const stream = new Subject();
  server.addHandler('work', async () => stream);
  const pending = lastValueFrom(
    await server.getHandlerByPattern('work')({}, context),
  );
  await new Promise((resolve) => setImmediate(resolve));
  const started = Date.now();
  await server.drain();
  assert.ok(Date.now() - started >= 15);
  assert.ok(Date.now() - started < 500);
  stream.next('finished');
  stream.complete();
  await pending;
});

const {
  eventRoutingKey,
  EVENT_HEADER,
  RETRY_HEADER,
} = require('../src/lib/event');
const event = () => ({
  id: 'bb6b555e-67bd-4c18-8ee9-1747c1dc2d51',
  type: 'task',
  action: 'assigned',
  source: 'w-task',
  occurredAt: '2026-11-17T03:00:00.000Z',
  correlationId: 'flow-123',
  data: { taskId: 'task-456' },
});

test('exchange, custom DLX/DLQ, retry defaults/validation and standard vhosts', () => {
  const env = {
    RABBITMQ_URI: 'amqp://localhost/production',
    RABBITMQ_QUEUE: 'worker',
    RABBITMQ_EXCHANGE: 'pm.events',
    RABBITMQ_DLX: 'pm.errors',
    RABBITMQ_DLQ: 'worker.errors',
    RABBITMQ_RETRY_DELAYS_MS: '200,400,800',
  };
  const options = resolveRabbitMQOptions({}, env);
  assert.equal(options.uri, env.RABBITMQ_URI);
  assert.equal(options.exchange, 'pm.events');
  assert.equal(options.dlx, 'pm.errors');
  assert.equal(options.dlq, 'worker.errors');
  assert.deepEqual(options.retryDelaysMs, [200, 400, 800]);
  assert.deepEqual(config().retryDelaysMs, [5000, 30000, 120000]);
  assert.equal(config().dlx, 'unit-test.dlx');
  for (const value of [
    '',
    '-1',
    '1.5',
    'NaN',
    ' 3 ',
    'Infinity',
    '9007199254740992',
    '0',
    '1,',
    ',1',
    '1,,2',
    '1, 2',
    '+1',
    '1e3',
    'NONE',
    'none,1',
  ]) {
    assert.throws(
      () =>
        resolveRabbitMQOptions({}, { ...env, RABBITMQ_RETRY_DELAYS_MS: value }),
      /RETRY_DELAYS_MS/,
    );
  }
  assert.deepEqual(
    resolveRabbitMQOptions({}, { ...env, RABBITMQ_RETRY_DELAYS_MS: 'none' })
      .retryDelaysMs,
    [],
  );
  assert.deepEqual(
    resolveRabbitMQOptions({ retryDelaysMs: [] }, env).retryDelaysMs,
    [],
  );
  for (const retryDelaysMs of [
    [0],
    [-1],
    [1.5],
    [NaN],
    [Infinity],
    ['200'],
    'none',
    [Number.MAX_SAFE_INTEGER + 1],
  ]) {
    assert.throws(
      () => resolveRabbitMQOptions({ ...config(), retryDelaysMs }, {}),
      /RETRY_DELAYS_MS/,
    );
  }
  assert.throws(
    () =>
      resolveRabbitMQOptions({
        ...config(),
        queue: 'q'.repeat(246),
        exchange: 'pm.events',
      }),
    /queue|QUEUE/,
  );
  assert.equal(Object.hasOwn(config(), 'retryCount'), false);
  for (const options of [
    { dlq: 'unit-test' },
    { exchange: 'pm', dlx: 'pm' },
    { dlx: 'amq.reserved' },
  ]) {
    assert.throws(() =>
      resolveRabbitMQOptions({ ...config(), ...options }, {}),
    );
  }
});

test('validates business envelope and generates a deterministic routing key', () => {
  assert.equal(eventRoutingKey(event()), 'task.assigned');
  for (const invalid of [
    null,
    [],
    {},
    { ...event(), id: 'bad' },
    { ...event(), type: 'task.*' },
    { ...event(), action: 'task.assigned' },
    { ...event(), occurredAt: 'yesterday' },
    { ...event(), occurredAt: '2026-02-31T00:00:00.000Z' },
    { ...event(), data: undefined },
  ]) {
    assert.throws(() => eventRoutingKey(invalid), /event/);
  }
});

test('low-level exchange publishing preserves the Nest packet; direct APIs remain separate', async () => {
  const service = new RabbitMQService({ ...config(), exchange: 'pm.events' });
  const calls = [];
  service.eventPublisher.publish = async (...args) => calls.push(args);
  await service.publishEvent(event());
  assert.equal(calls[0][0], 'pm.events');
  assert.equal(calls[0][1], 'task.assigned');
  assert.deepEqual(JSON.parse(calls[0][2]), {
    pattern: 'task.assigned',
    data: event(),
  });
  assert.equal(calls[0][3].headers[EVENT_HEADER], 1);
  assert.equal(service.clients.size, 0);
  await service.onApplicationShutdown();
  await assert.rejects(service.publishEvent(event()), /shutting down/);
});

test('only exact event handlers create bindings, never RPC handlers', () => {
  const server = new RabbitMQServer({ ...config(), exchange: 'pm.events' });
  server.addHandler('user.find', async () => ({}), false);
  server.addHandler('task.assigned', async () => undefined, true);
  assert.deepEqual([...server.eventPatterns], ['task.assigned']);
  assert.throws(
    () => server.addHandler('task.*', async () => undefined, true),
    /exact/,
  );
  assert.throws(
    () => server.addHandler('task.assigned', async () => undefined, true),
    /Duplicate/,
  );
});

function eventFixture(
  retryDelaysMs = [5000, 30000, 120000],
  count = 0,
  publisher,
) {
  const calls = [];
  const server = new RabbitMQServer(
    { ...config(), exchange: 'pm.events', retryDelaysMs },
    publisher ?? {
      publish: async (...args) => calls.push(['publish', ...args]),
      close: async () => {},
    },
  );
  const channel = {
    ack: () => calls.push(['ack']),
    nack: () => calls.push(['nack']),
    close: async () => calls.push(['close']),
  };
  const message = {
    content: Buffer.from(
      JSON.stringify({ pattern: 'task.assigned', data: event() }),
    ),
    fields: { exchange: 'pm.events', routingKey: 'task.assigned' },
    properties: { messageId: event().id, headers: {} },
  };
  server.events.set(message, { count, key: 'task.assigned' });
  return {
    calls,
    server,
    channel,
    message,
    context: new RmqContext([message, channel, 'task.assigned']),
  };
}

test('each failure uses its TTL tier, then exhausts to DLQ with a safe error summary', async () => {
  const error = Object.assign(new Error('password=secret\nprivate failure'), {
    code: 'ECONNRESET',
  });
  for (const [delays, count, target] of [
    [[5000, 30000, 120000], 0, 'unit-test.retry.5s'],
    [[5000, 30000, 120000], 1, 'unit-test.retry.30s'],
    [[5000, 30000, 120000], 2, 'unit-test.retry.2m'],
    [[200], 0, 'unit-test.retry.200ms'],
    [[5000, 30000, 120000], 3, 'unit-test'],
    [[], 0, 'unit-test'],
  ]) {
    const { server, context, calls, message } = eventFixture(delays, count);
    message.properties.headers = {
      'x-origin-queue': 'unit-test',
      'x-original-routing-key': 'task.assigned',
      custom: 'preserved',
    };
    await server.settle(context, false, false, error);
    const retry = count < delays.length;
    assert.equal(calls[0][0], 'publish');
    assert.equal(calls[0][1], retry ? '' : 'unit-test.dlx');
    assert.equal(calls[0][2], target);
    assert.deepEqual(calls[0][3], message.content);
    const headers = calls[0][4].headers;
    assert.equal(headers[RETRY_HEADER], retry ? count + 1 : count);
    assert.equal(headers['x-origin-queue'], 'unit-test');
    assert.equal(headers['x-original-routing-key'], 'task.assigned');
    assert.equal(headers.custom, 'preserved');
    if (!retry) {
      assert.equal(headers['x-failure-reason'], 'attempts-exhausted');
      assert.deepEqual(
        JSON.parse(headers['x-error']),
        toSafeErrorSummary(error),
      );
      assert.doesNotMatch(headers['x-error'], /secret|private|password/);
    }
    assert.deepEqual(calls[1], ['ack']);
    await server.settle(context, false, false, error);
    assert.equal(calls.length, 2);
  }
});

test('topology declares durable TTL tiers only for exchange consumers', async () => {
  for (const exchange of ['', 'pm.events']) {
    const calls = [];
    const channel = Object.fromEntries(
      ['assertExchange', 'assertQueue', 'bindQueue'].map((method) => [
        method,
        async (...args) => calls.push([method, ...args]),
      ]),
    );
    await declareTopology(channel, 'unit-test', { ...config(), exchange });
    const tiers = calls.filter(
      (call) => call[0] === 'assertQueue' && call[1].includes('.retry.'),
    );
    assert.deepEqual(
      tiers,
      exchange
        ? [5000, 30000, 120000].map((delay, index) => [
            'assertQueue',
            `unit-test.retry.${['5s', '30s', '2m'][index]}`,
            {
              durable: true,
              arguments: {
                'x-queue-type': 'quorum',
                'x-message-ttl': delay,
                'x-dead-letter-exchange': '',
                'x-dead-letter-routing-key': 'unit-test',
                'x-dead-letter-strategy': 'at-least-once',
                'x-overflow': 'reject-publish',
              },
            },
          ])
        : [],
    );
  }
});

test('recognises non-retryable errors including RpcException payloads and cyclic wrappers', async () => {
  const { RpcException } = require('@nestjs/microservices');
  const error = new NonRetryableError('private-reason', {
    cause: new Error('private-cause'),
  });
  assert.equal(error.name, 'NonRetryableError');
  assert.equal(error.reason, 'private-reason');
  assert.equal(error.cause.message, 'private-cause');
  for (const wrapped of [
    error,
    new RpcException(error),
    new RpcException({ nonRetryable: true }),
    { cause: error },
  ]) {
    assert.equal(isNonRetryableError(wrapped), true);
    const { server, context, calls } = eventFixture();
    await server.settle(context, false, false, wrapped);
    assert.equal(calls[0][1], 'unit-test.dlx');
    assert.equal(calls[0][4].headers['x-failure-reason'], 'non-retryable');
    assert.deepEqual(
      JSON.parse(calls[0][4].headers['x-error']),
      toSafeErrorSummary(wrapped),
    );
  }
  const cycle = {};
  cycle.cause = cycle;
  for (const ordinary of [
    null,
    'NonRetryableError',
    new Error('failure'),
    { nonRetryable: false },
    cycle,
  ])
    assert.equal(isNonRetryableError(ordinary), false);
});

test('handler errors reach settlement and retry returns pass routing checks', async () => {
  for (const callback of [
    () => {
      throw new NonRetryableError('secret');
    },
    async () => throwError(() => new NonRetryableError('secret')),
  ]) {
    const { server, channel, calls, message } = eventFixture();
    server.events.delete(message);
    message.fields = { exchange: '', routingKey: 'unit-test' };
    message.properties.headers = {
      'x-rmq-event': 1,
      'x-retry-count': 1,
      'x-origin-queue': 'unit-test',
      'x-original-routing-key': 'task.assigned',
    };
    server.addHandler('task.assigned', callback, true);
    await server.handleMessage(message, channel);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(calls[0][4].headers['x-failure-reason'], 'non-retryable');
    assert.equal(calls[0][4].headers['x-retry-count'], 1);
  }
});

test('real Nest EventPattern pipeline preserves NonRetryableError before the default RPC filter erases it', async () => {
  const { Controller, Module } = require('@nestjs/common');
  const { NestFactory } = require('@nestjs/core');
  const { EventPattern, RpcException } = require('@nestjs/microservices');
  const { startRabbitMQ } = require('../src');
  let invoked = 0;
  class Handlers {
    fail(data) {
      invoked++;
      const error = new NonRetryableError('private-handler-reason', {
        cause: new Error('password=private-cause'),
      });
      if (data.data.wrapped) throw new RpcException(error);
      throw error;
    }
  }
  Controller()(Handlers);
  EventPattern('task.assigned')(
    Handlers.prototype,
    'fail',
    Object.getOwnPropertyDescriptor(Handlers.prototype, 'fail'),
  );
  class App {}
  Module({
    imports: [RabbitMQModule.forRoot({ ...config(), exchange: 'pm.events' })],
    controllers: [Handlers],
  })(App);
  const app = await NestFactory.create(App, {
    logger: false,
    abortOnError: false,
  });
  const rabbit = app.get(RabbitMQService);
  // Boot Nest's actual microservice listener and handler pipeline without broker I/O.
  rabbit.server.listen = async (callback) => callback();
  const transferred = [];
  rabbit.server.eventPublisher.publish = async (...args) =>
    transferred.push(args);
  try {
    await app.init();
    await startRabbitMQ(app);
    for (const wrapped of [false, true]) {
      const { message, channel, calls } = eventFixture();
      message.content = Buffer.from(
        JSON.stringify({
          pattern: 'task.assigned',
          data: { ...event(), data: { wrapped } },
        }),
      );
      await rabbit.server.handleMessage(message, channel);
      await new Promise((resolve) => setImmediate(resolve));
      const headers = transferred.at(-1)[3].headers;
      assert.equal(transferred.at(-1)[0], 'unit-test.dlx');
      assert.equal(headers['x-failure-reason'], 'non-retryable');
      assert.equal(headers['x-retry-count'], 0);
      assert.doesNotMatch(headers['x-error'], /private|password/);
      assert.deepEqual(calls, [['ack']]);
    }
    assert.equal(invoked, 2);
  } finally {
    await app.close();
  }
});

test('settlement waits for publish; failure leaves original unacked and recovers channel', async () => {
  let release;
  const published = new Promise((resolve) => {
    release = resolve;
  });
  const { server, context, calls } = eventFixture([5000, 30000, 120000], 0, {
    publish: () => published,
    close: async () => {},
  });
  const pending = server.settle(context, false);
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(calls, []);
  release();
  await pending;
  assert.deepEqual(calls, [['ack']]);

  const failed = eventFixture([5000, 30000, 120000], 0, {
    publish: async () => {
      throw new Error('unroutable');
    },
    close: async () => {},
  });
  await failed.server.settle(failed.context, false);
  assert.deepEqual(failed.calls, [['close']]);
  assert.equal(failed.server.settled.has(failed.message), false);
});

test('malformed exchange event is transferred to DLQ without retry', async () => {
  const { server, channel, calls, message } = eventFixture([
    5000, 30000, 120000,
  ]);
  message.content = Buffer.from('invalid json');
  server.events.delete(message);
  await server.handleMessage(message, channel);
  assert.equal(calls[0][1], 'unit-test.dlx');
  assert.equal(calls[0][4].headers['x-failure-reason'], 'invalid-event');
  const summary = JSON.parse(calls[0][4].headers['x-error']);
  assert.deepEqual(summary, toSafeErrorSummary(new SyntaxError('ignored')));
  assert.deepEqual(calls[1], ['ack']);
});

const { EVENT_VERSION_HEADER } = require('../src/lib/event');
const { EventPublisher } = require('../src/lib/event-publisher');

test('validates optional event version and rejects non-positive or non-integer versions', () => {
  assert.equal(eventRoutingKey({ ...event(), version: 1 }), 'task.assigned');
  assert.equal(eventRoutingKey({ ...event(), version: 12 }), 'task.assigned');
  for (const version of [0, -1, 1.5, '1', Number.NaN, Infinity, null, true]) {
    assert.throws(() => eventRoutingKey({ ...event(), version }), /event/);
  }
});

test('publishEvent sets x-event-version header and supports non-mandatory mode and exchange override', async () => {
  const service = new RabbitMQService({ ...config(), exchange: 'pm.events' });
  const calls = [];
  service.eventPublisher.publish = async (...args) => calls.push(args);
  service.eventPublisher.ensureTopicExchange = async () => {};

  await service.publishEvent({ ...event(), version: 2 });
  assert.equal(calls[0][0], 'pm.events');
  assert.equal(calls[0][3].mandatory, true);
  assert.equal(calls[0][3].headers[EVENT_HEADER], 1);
  assert.equal(calls[0][3].headers[EVENT_VERSION_HEADER], 2);

  await service.publishEvent(event());
  assert.equal(calls[1][3].mandatory, true);
  assert.equal(calls[1][3].headers[EVENT_VERSION_HEADER], undefined);

  await service.publishEvent(
    { ...event(), version: 1 },
    { mandatory: false, exchange: 'pm.override' },
  );
  assert.equal(calls[2][0], 'pm.override');
  assert.equal(calls[2][3].mandatory, false);
  assert.equal(calls[2][3].headers[EVENT_VERSION_HEADER], 1);

  const noExchangeService = new RabbitMQService(config());
  const noExchangeCalls = [];
  const ensured = [];
  noExchangeService.eventPublisher.publish = async (...args) =>
    noExchangeCalls.push(args);
  noExchangeService.eventPublisher.ensureTopicExchange = async (ex) =>
    ensured.push(ex);
  await assert.rejects(
    noExchangeService.publishEvent({ ...event(), version: 1 }),
    /RABBITMQ_EXCHANGE/,
  );
  await noExchangeService.publishEvent(
    { ...event(), version: 1 },
    { exchange: 'pm.events', mandatory: false },
  );
  assert.deepEqual(ensured, ['pm.events']);
  assert.equal(noExchangeCalls[0][0], 'pm.events');
  assert.equal(noExchangeCalls[0][3].mandatory, false);
});

test('EventPublisher supports mandatory: false while keeping mandatory: true default', async () => {
  const publisher = new EventPublisher({ ...config(), exchange: 'pm.events' });
  const published = [];
  publisher.channel = {
    publish: async (exchange, key, content, opts) => {
      published.push({ exchange, key, content, opts });
    },
    addSetup: async () => {},
    close: async () => {},
  };

  await publisher.publish('pm.events', 'task.completed', Buffer.from('{}'), {
    headers: { 'x-event-version': 1 },
  });
  assert.equal(published[0].opts.mandatory, true);
  assert.equal(published[0].opts.persistent, true);
  assert.equal(typeof published[0].opts.headers['x-rmq-transfer-id'], 'string');

  await publisher.publish('pm.events', 'task.completed', Buffer.from('{}'), {
    mandatory: false,
    headers: { 'x-event-version': 1 },
  });
  assert.equal(published[1].opts.mandatory, false);
  assert.equal(published[1].opts.persistent, true);
  assert.equal(published[1].opts.headers['x-rmq-transfer-id'], undefined);
  assert.equal(published[1].opts.headers['x-event-version'], 1);
});

test('EventPublisher disconnect and channel error paths log structured summaries via RabbitMQLogger without leaking EV4 fixtures', async () => {
  const amqpConnMgr = require('amqp-connection-manager');
  const fakeConnection = new EventEmitter();
  const fakeChannel = new EventEmitter();
  fakeChannel.close = async () => {};
  fakeConnection.close = async () => {};
  fakeConnection.createChannel = () => fakeChannel;

  const origConnect = amqpConnMgr.connect;
  amqpConnMgr.connect = () => fakeConnection;

  const captured = [];
  const baseProto = Object.getPrototypeOf(RabbitMQLogger.prototype);
  const origWarn = baseProto.warn;
  const origError = baseProto.error;
  baseProto.warn = function (msg) {
    captured.push({ level: 'warn', msg: String(msg) });
  };
  baseProto.error = function (msg) {
    captured.push({ level: 'error', msg: String(msg) });
  };

  const publisher = new EventPublisher({ ...config(), exchange: 'pm.events' });
  try {
    publisher.getChannel();

    const ev4Err = Object.assign(
      new Error(
        '{"password":\n"ev4-pub-nl-secret"}; Cookie: sid=ev4-pub-c1; rm=ev4-pub-c2; ' +
          'Authorization: Basic\r\n ZXZ0ZXN0OmZha2U=; %70assword=ev4-pub-urlenc',
      ),
      {
        name: 'ev4_private_note',
        code: 's7pass',
        cause: new Error('password=ev4-pub-cause-secret'),
      },
    );

    fakeConnection.emit('disconnect', { err: ev4Err });
    fakeChannel.emit('error', ev4Err);
    fakeChannel.emit(
      'error',
      Object.assign(new Error('mongodb://u:ev4-pub-uri-secret@h'), {
        name: 'IllegalOperationError',
        code: 'ECONNRESET',
      }),
    );

    assert.equal(captured.length, 3);

    const disc = JSON.parse(captured[0].msg);
    assert.equal(captured[0].level, 'warn');
    assert.equal(disc.event, 'RabbitMQ publisher disconnected');
    assert.equal(disc.name, 'Error');
    assert.equal(disc.code, 'UNKNOWN');
    assert.equal(Object.hasOwn(disc, 'message'), false);

    const chErr1 = JSON.parse(captured[1].msg);
    assert.equal(captured[1].level, 'error');
    assert.equal(chErr1.event, 'RabbitMQ publisher channel error');
    assert.equal(chErr1.name, 'Error');
    assert.equal(chErr1.code, 'UNKNOWN');
    assert.equal(Object.hasOwn(chErr1, 'message'), false);

    const chErr2 = JSON.parse(captured[2].msg);
    assert.equal(chErr2.event, 'RabbitMQ publisher channel error');
    assert.equal(chErr2.name, 'IllegalOperationError');
    assert.equal(chErr2.code, 'ECONNRESET');
    assert.equal(chErr2.category, 'broker_unavailable');
    assert.equal(Object.hasOwn(chErr2, 'message'), false);

    const allLogs = captured.map((c) => c.msg).join('\n');
    for (const secret of [
      'ev4-pub-nl-secret',
      'ev4-pub-c1',
      'ev4-pub-c2',
      'ZXZ0ZXN0OmZha2U=',
      'ev4-pub-urlenc',
      'ev4-pub-cause-secret',
      'ev4-pub-uri-secret',
      'ev4_private_note',
      's7pass',
    ]) {
      assert.equal(
        allLogs.includes(secret),
        false,
        `Expected secret "${secret}" to be absent from EventPublisher logs`,
      );
    }
  } finally {
    await publisher.close();
    amqpConnMgr.connect = origConnect;
    baseProto.warn = origWarn;
    baseProto.error = origError;
  }
});

require('reflect-metadata');
const { test } = require('node:test');
const assert = require('node:assert/strict');
const { Controller, Module, UseFilters } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  MessagePattern,
  EventPattern,
  ClientProxyFactory,
  Transport,
  RpcException,
} = require('@nestjs/microservices');
const { IsString } = require('class-validator');
const { firstValueFrom } = require('rxjs');
const lib = { ...require('../dist'), ...require('../dist/worker') };
const method = (decorator, cls, name) =>
  decorator(
    cls.prototype,
    name,
    Object.getOwnPropertyDescriptor(cls.prototype, name),
  );
const parameter = (decorator, cls, name, index) =>
  decorator(cls.prototype, name, index);
class Input {}
IsString()(Input.prototype, 'name');
class ControllerImpl {
  run(input, actor, requestId, key) {
    return {
      name: input.name,
      actor: { ...actor, permissions: [...actor.permissions] },
      requestId,
      key,
    };
  }
  optional(actor, key, requestId) {
    return {
      actor: actor ? actor.userId : null,
      key: key ?? null,
      requestId: requestId ?? null,
    };
  }
  empty() {
    return 'ok';
  }
  crash() {
    throw new Error('private secret');
  }
  rpc() {
    throw new RpcException({
      statusCode: 409,
      code: 'CONFLICT',
      message: 'Conflict',
    });
  }
  event() {}
}
Controller()(ControllerImpl);
for (const [name, pattern] of [
  ['run', 'run'],
  ['optional', 'optional'],
  ['empty', 'empty'],
  ['crash', 'crash'],
  ['rpc', 'rpc'],
])
  method(MessagePattern(pattern), ControllerImpl, name);
method(EventPattern('event'), ControllerImpl, 'event');
parameter(lib.GatewayInput(Input), ControllerImpl, 'run', 0);
parameter(lib.CurrentActor(), ControllerImpl, 'run', 1);
parameter(lib.RequestId(), ControllerImpl, 'run', 2);
parameter(lib.IdempotencyKey(), ControllerImpl, 'run', 3);
for (const name of ['empty', 'crash', 'rpc', 'optional'])
  method(lib.NoInput(), ControllerImpl, name);
method(
  UseFilters(
    new (lib.createGatewayErrorFilter({
      service: 'test',
      map: () => undefined,
    }))(),
  ),
  ControllerImpl,
  'run',
);
for (const name of ['empty', 'crash', 'rpc', 'optional'])
  method(
    UseFilters(
      new (lib.createGatewayErrorFilter({
        service: 'test',
        map: () => undefined,
      }))(),
    ),
    ControllerImpl,
    name,
  );
parameter(lib.CurrentActor({ optional: true }), ControllerImpl, 'optional', 0);
parameter(lib.IdempotencyKey(), ControllerImpl, 'optional', 1);
parameter(lib.RequestId(), ControllerImpl, 'optional', 2);
class App {}
Module({
  imports: [lib.GatewayRpcModule.forRoot()],
  controllers: [ControllerImpl],
})(App);
test('TCP microservice validates inputs, actor, metadata and errors', async () => {
  const app = await NestFactory.createMicroservice(App, {
    transport: Transport.TCP,
    options: { host: '127.0.0.1', port: 0 },
    logger: false,
  });
  await app.listen();
  const port = app.unwrap().address().port;
  const client = ClientProxyFactory.create({
    transport: Transport.TCP,
    options: { host: '127.0.0.1', port },
  });
  const send = (pattern, data) => firstValueFrom(client.send(pattern, data));
  try {
    assert.deepEqual(
      await send('run', {
        name: 'ok',
        user: { sub: 's', iss: 'i', permissions: ['read'] },
        requestId: 'r',
        idempotencyKey: 'k',
      }),
      {
        name: 'ok',
        actor: { userId: 's', issuer: 'i', permissions: ['read'] },
        requestId: 'r',
        key: 'k',
      },
    );
    await assert.rejects(
      send('run', { name: 1, user: { sub: 's', iss: 'i' }, requestId: 'r' }),
      (e) =>
        e.statusCode === 400 &&
        e.code === 'VALIDATION_ERROR' &&
        e.details.fields[0] === 'name',
    );
    await assert.rejects(
      send('run', { name: 'ok', requestId: 'r' }),
      (e) => e.statusCode === 401 && e.code === 'UNAUTHENTICATED',
    );
    assert.deepEqual(await send('optional', { requestId: 'r' }), {
      actor: null,
      key: null,
      requestId: 'r',
    });
    assert.deepEqual(
      await send('optional', { user: { sub: 's', iss: 'i' }, requestId: 'r' }),
      { actor: 's', key: null, requestId: 'r' },
    );
    for (const user of [
      null,
      {},
      { sub: 's' },
      { sub: 's', iss: 'i', permissions: 'bad' },
      { sub: '  ', iss: 'i' },
      { sub: 's', iss: '  ' },
    ]) {
      await assert.rejects(
        send('optional', { user, requestId: 'r' }),
        (e) => e.statusCode === 401 && e.code === 'UNAUTHENTICATED',
      );
    }
    assert.deepEqual(
      await send('optional', { requestId: 123, idempotencyKey: false }),
      { actor: null, key: null, requestId: null },
    );
    assert.deepEqual(await send('optional', {}), {
      actor: null,
      key: null,
      requestId: null,
    });
    assert.equal(await send('empty', { requestId: 'r' }), 'ok');
    await assert.rejects(
      send('empty', { requestId: 'r', extra: true }),
      (e) => e.statusCode === 400 && e.details.fields[0] === 'extra',
    );
    await assert.rejects(
      send('crash', { requestId: 'r' }),
      (e) =>
        e.statusCode === 500 &&
        e.message === 'Internal test error' &&
        !JSON.stringify(e).includes('private secret'),
    );
    await assert.rejects(
      send('rpc', { requestId: 'r' }),
      (e) => e.statusCode === 409 && e.code === 'CONFLICT',
    );
  } finally {
    client.close();
    await app.close();
  }
});
test('boot fails for missing message input but ignores events', async () => {
  class Bad {
    bad() {}
    event() {}
  }
  Controller()(Bad);
  method(MessagePattern('missing'), Bad, 'bad');
  method(EventPattern('ignored'), Bad, 'event');
  assert.deepEqual(lib.findHandlersMissingInput([new Bad()]), ['missing']);
  class BadApp {}
  Module({ imports: [lib.GatewayRpcModule.forRoot()], controllers: [Bad] })(
    BadApp,
  );
  const app = await NestFactory.createMicroservice(BadApp, {
    transport: Transport.TCP,
    options: { port: 0 },
    logger: false,
    abortOnError: false,
  });
  try {
    await assert.rejects(app.listen(), /missing/);
  } finally {
    await app.close();
  }
});

test('boot rejects a DTO declaring a reserved key', async () => {
  class BadDto {}
  IsString()(BadDto.prototype, 'user');
  class BadController {
    bad() {}
  }
  Controller()(BadController);
  method(MessagePattern('bad-dto'), BadController, 'bad');
  parameter(lib.GatewayInput(BadDto), BadController, 'bad', 0);
  class BadApp {}
  Module({
    imports: [lib.GatewayRpcModule.forRoot()],
    controllers: [BadController],
  })(BadApp);
  const app = await NestFactory.createMicroservice(BadApp, {
    transport: Transport.TCP,
    options: { port: 0 },
    logger: false,
    abortOnError: false,
  });
  try {
    await assert.rejects(app.listen(), /reserved keys: user/);
  } finally {
    await app.close();
  }
});

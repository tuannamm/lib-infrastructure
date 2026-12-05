require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const { Controller, Module, UseFilters } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  MessagePattern,
  EventPattern,
  Payload,
  ClientProxyFactory,
  Transport,
  RpcException,
} = require('@nestjs/microservices');
const { IsString } = require('class-validator');
const { firstValueFrom } = require('rxjs');
const lib = { ...require('../src'), ...require('../src/worker') };
const method = (decorator, cls, name) =>
  decorator(
    cls.prototype,
    name,
    Object.getOwnPropertyDescriptor(cls.prototype, name),
  );
const parameter = (decorator, cls, name, index) =>
  decorator(cls.prototype, name, index);
const paramTypes = (cls, name, types) =>
  Reflect.defineMetadata('design:paramtypes', types, cls.prototype, name);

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
parameter(Payload(), ControllerImpl, 'run', 0);
parameter(lib.CurrentActor(), ControllerImpl, 'run', 1);
parameter(lib.RequestId(), ControllerImpl, 'run', 2);
parameter(lib.IdempotencyKey(), ControllerImpl, 'run', 3);
paramTypes(ControllerImpl, 'run', [Input, Object, String, String]);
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

test('TCP microservice validates @Payload inputs, implicit no-input, actor, metadata and errors', async () => {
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

test('boot fails for invalid @Payload metatype but ignores events', async () => {
  class Bad {
    bad(_input) {}
    event(_input) {}
  }
  Controller()(Bad);
  method(MessagePattern('bad-metatype'), Bad, 'bad');
  parameter(Payload(), Bad, 'bad', 0);
  paramTypes(Bad, 'bad', [Object]);
  method(EventPattern('ignored'), Bad, 'event');
  parameter(Payload(), Bad, 'event', 0);
  paramTypes(Bad, 'event', [Object]);

  const issues = lib.findGatewayRpcIssues([new Bad()]);
  assert.equal(issues.length, 1);
  assert.match(issues[0], /Bad\.bad/);
  assert.match(issues[0], /bad-metatype/);

  class BadApp {}
  Module({ imports: [lib.GatewayRpcModule.forRoot()], controllers: [Bad] })(
    BadApp,
  );
  await assert.rejects(
    NestFactory.createMicroservice(BadApp, {
      transport: Transport.TCP,
      options: { port: 0 },
      logger: false,
      abortOnError: false,
    }),
    /Bad\.bad.*bad-metatype/,
  );
});

test('boot rejects a DTO declaring a reserved key', async () => {
  class BadDto {}
  IsString()(BadDto.prototype, 'user');
  class BadController {
    bad(_input) {}
  }
  Controller()(BadController);
  method(MessagePattern('bad-dto'), BadController, 'bad');
  parameter(Payload(), BadController, 'bad', 0);
  paramTypes(BadController, 'bad', [BadDto]);
  class BadApp {}
  Module({
    imports: [lib.GatewayRpcModule.forRoot()],
    controllers: [BadController],
  })(BadApp);
  await assert.rejects(
    NestFactory.createMicroservice(BadApp, {
      transport: Transport.TCP,
      options: { port: 0 },
      logger: false,
      abortOnError: false,
    }),
    /BadController\.bad.*bad-dto.*reserved keys: user/,
  );
});

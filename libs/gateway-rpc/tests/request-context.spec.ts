require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const {
  Controller,
  Get,
  Module,
  Scope,
  UseFilters,
} = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ClientProxyFactory,
  MessagePattern,
  Payload,
  Transport,
} = require('@nestjs/microservices');
const { IsString } = require('class-validator');
const { firstValueFrom, Observable, of } = require('rxjs');
const { RequestContext } = require('@lib-infrastructure/core');
const w = require('../src/worker');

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

test('GatewayRequestContextInterceptor sets RequestContext for RPC calls and ignores non-RPC contexts', async () => {
  const interceptor = new w.GatewayRequestContextInterceptor();
  const rpcCtx = (data) => ({
    getType: () => 'rpc',
    switchToRpc: () => ({ getData: () => data }),
  });

  const seenWithId = await firstValueFrom(
    interceptor.intercept(rpcCtx({ requestId: 'req-unit-1' }), {
      handle: () =>
        new Observable((subscriber) => {
          const syncCtx = RequestContext.current();
          setTimeout(() => {
            subscriber.next({ syncCtx, asyncCtx: RequestContext.current() });
            subscriber.complete();
          }, 5);
        }),
    }),
  );
  assert.deepEqual(seenWithId, {
    syncCtx: { requestId: 'req-unit-1' },
    asyncCtx: { requestId: 'req-unit-1' },
  });
  assert.equal(RequestContext.current(), undefined);

  for (const badData of [{}, { requestId: '' }, { requestId: '   ' }, { requestId: 42 }, null]) {
    const seen = await firstValueFrom(
      interceptor.intercept(rpcCtx(badData), {
        handle: () => of(RequestContext.current()),
      }),
    );
    assert.equal(seen?.requestId, undefined);
  }

  const httpSeen = await firstValueFrom(
    interceptor.intercept(
      { getType: () => 'http' },
      { handle: () => of(RequestContext.current()) },
    ),
  );
  assert.equal(httpSeen, undefined);
});

test('GatewayRpcModule wires RequestContext for every @MessagePattern handler (payload, no-input, scoped, concurrent, hybrid)', async () => {
  class EchoDto {}
  IsString()(EchoDto.prototype, 'value');

  const ErrorFilter = w.createGatewayErrorFilter({
    service: 'ctx-test',
    map: () => undefined,
  });

  class HttpController {
    ping() {
      return { ctx: RequestContext.current() ?? null };
    }
  }
  Controller()(HttpController);
  method(Get('ping'), HttpController, 'ping');

  class RpcController {
    async withPayload(input) {
      const before = RequestContext.current();
      await new Promise((resolve) => setTimeout(resolve, input.value === 'slow' ? 25 : 5));
      const after = RequestContext.current();
      return {
        value: input.value,
        before: before?.requestId ?? null,
        after: after?.requestId ?? null,
      };
    }

    async withoutPayload() {
      const before = RequestContext.current();
      await Promise.resolve();
      const after = RequestContext.current();
      return {
        hasContext: before !== undefined,
        before: before?.requestId ?? null,
        after: after?.requestId ?? null,
      };
    }
  }
  Controller()(RpcController);
  UseFilters(new ErrorFilter())(RpcController);
  method(MessagePattern('ctx.payload'), RpcController, 'withPayload');
  parameter(Payload(), RpcController, 'withPayload', 0);
  paramTypes(RpcController, 'withPayload', [EchoDto]);
  method(MessagePattern('ctx.empty'), RpcController, 'withoutPayload');

  class ScopedController {
    async scoped() {
      await Promise.resolve();
      return { requestId: RequestContext.current()?.requestId ?? null };
    }
  }
  Controller({ scope: Scope.REQUEST })(ScopedController);
  UseFilters(new ErrorFilter())(ScopedController);
  method(MessagePattern('ctx.scoped'), ScopedController, 'scoped');

  class HybridApp {}
  Module({
    imports: [w.GatewayRpcModule.forRoot()],
    controllers: [HttpController, RpcController, ScopedController],
  })(HybridApp);

  const app = await NestFactory.create(HybridApp, { logger: false });
  const ms = app.connectMicroservice({
    transport: Transport.TCP,
    options: { host: '127.0.0.1', port: 0 },
  });
  await app.init();
  await app.startAllMicroservices();
  await app.listen(0, '127.0.0.1');

  const httpPort = app.getHttpServer().address().port;
  const tcpPort = ms.unwrap().address().port;
  const client = ClientProxyFactory.create({
    transport: Transport.TCP,
    options: { host: '127.0.0.1', port: tcpPort },
  });
  const send = (pattern, data) => firstValueFrom(client.send(pattern, data));

  try {
    const [slow, fast] = await Promise.all([
      send('ctx.payload', { value: 'slow', requestId: 'req-slow' }),
      send('ctx.payload', { value: 'fast', requestId: 'req-fast' }),
    ]);
    assert.deepEqual(slow, {
      value: 'slow',
      before: 'req-slow',
      after: 'req-slow',
    });
    assert.deepEqual(fast, {
      value: 'fast',
      before: 'req-fast',
      after: 'req-fast',
    });

    assert.deepEqual(await send('ctx.empty', { requestId: 'req-empty' }), {
      hasContext: true,
      before: 'req-empty',
      after: 'req-empty',
    });

    assert.deepEqual(await send('ctx.empty', {}), {
      hasContext: true,
      before: null,
      after: null,
    });

    assert.deepEqual(await send('ctx.scoped', { requestId: 'req-scoped' }), {
      requestId: 'req-scoped',
    });

    const httpRes = await fetch(`http://127.0.0.1:${httpPort}/ping`);
    assert.equal(httpRes.status, 200);
    assert.deepEqual(JSON.parse(await httpRes.text()), { ctx: null });
    assert.equal(RequestContext.current(), undefined);
  } finally {
    client.close();
    await app.close();
  }
});

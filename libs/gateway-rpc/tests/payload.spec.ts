require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const {
  Body,
  Controller,
  Get,
  Module,
  Post,
  Scope,
  Sse,
  UseFilters,
} = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  ClientProxyFactory,
  Ctx,
  MessagePattern,
  Payload,
  Transport,
} = require('@nestjs/microservices');
const { IsString, IsInt } = require('class-validator');
const { firstValueFrom, of } = require('rxjs');
const { defineListSpec } = require('@lib-infrastructure/pagination');
const w = require('../src/worker');
const { GatewayInputError } = require('../src');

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

const failValidation = (fn, fields, message = 'Invalid input fields') =>
  assert.throws(
    fn,
    (e) =>
      e instanceof GatewayInputError &&
      e.statusCode === 400 &&
      e.code === 'VALIDATION_ERROR' &&
      e.message === message &&
      assert.deepEqual(e.details.fields, fields) === undefined,
  );

test('GatewayInput and NoInput are removed from public API', () => {
  assert.equal('GatewayInput' in w, false);
  assert.equal('NoInput' in w, false);
  assert.equal('findHandlersMissingInput' in w, false);
});

test('readPayloadParams isolates @Payload metadata and ignores @Ctx and custom decorators', () => {
  class SampleDto {}
  class SampleController {
    handle(_ctx, _actor, _input, _reqId) {}
    empty() {}
  }
  parameter(Ctx(), SampleController, 'handle', 0);
  parameter(w.CurrentActor(), SampleController, 'handle', 1);
  parameter(Payload(), SampleController, 'handle', 2);
  parameter(w.RequestId(), SampleController, 'handle', 3);
  paramTypes(SampleController, 'handle', [Object, Object, SampleDto, String]);

  assert.deepEqual(w.readPayloadParams(SampleController.prototype, 'handle'), [
    { index: 2, data: undefined, metatype: SampleDto },
  ]);
  assert.deepEqual(
    w.readPayloadParams(SampleController.prototype, 'empty'),
    [],
  );
});

test('isConcreteDtoClass accepts concrete DTO subclasses and rejects Object, primitives, built-ins and non-functions', () => {
  class PlainDto {}
  class LegacyPage extends w.PageQuery({ defaultLimit: 10, maxLimit: 50 }) {}
  const spec = defineListSpec({
    sortable: { createdAt: { field: 'createdAt', type: 'date' } },
    defaultSort: { by: 'createdAt', order: 'desc' },
    limit: { default: 10, max: 50 },
  });
  class CursorPage extends w.CursorPageQuery(spec) {}

  assert.equal(w.isConcreteDtoClass(PlainDto), true);
  assert.equal(w.isConcreteDtoClass(LegacyPage), true);
  assert.equal(w.isConcreteDtoClass(CursorPage), true);

  for (const invalid of [
    undefined,
    null,
    'string',
    123,
    {},
    () => {},
    Object,
    String,
    Number,
    Boolean,
    Symbol,
    BigInt,
    Array,
    Function,
    Date,
    RegExp,
    Map,
    Set,
    WeakMap,
    WeakSet,
    Promise,
    Error,
    Buffer,
    ArrayBuffer,
    DataView,
    Uint8Array,
  ]) {
    assert.equal(
      w.isConcreteDtoClass(invalid),
      false,
      `Expected ${String(invalid)} to be rejected`,
    );
  }
});

test('boot check fails at module instantiation for every invalid @Payload case naming controller, handler and pattern', async () => {
  class ValidDto {}
  IsString()(ValidDto.prototype, 'name');

  class ReservedUserDto {}
  IsString()(ReservedUserDto.prototype, 'user');

  class ReservedReqDto {}
  IsString()(ReservedReqDto.prototype, 'requestId');

  class ReservedIdemDto {}
  IsString()(ReservedIdemDto.prototype, 'idempotencyKey');

  const cases = [
    {
      label: 'Object metatype (synthetic erased type)',
      pattern: 'case.object',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [Object]);
      },
      match: /CaseController\.run \(pattern: case\.object\).*concrete DTO class \(got Object\)/,
    },
    {
      label: 'Function metatype (synthetic type-only class import)',
      pattern: 'case.function',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [Function]);
      },
      match: /CaseController\.run \(pattern: case\.function\).*concrete DTO class \(got Function\)/,
    },
    {
      label: 'undefined metatype (missing emitDecoratorMetadata)',
      pattern: 'case.undefined',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
      },
      match: /CaseController\.run \(pattern: case\.undefined\).*concrete DTO class \(got undefined\)/,
    },
    {
      label: 'String primitive metatype',
      pattern: 'case.string',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [String]);
      },
      match: /CaseController\.run \(pattern: case\.string\).*concrete DTO class \(got String\)/,
    },
    {
      label: 'Number primitive metatype',
      pattern: 'case.number',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [Number]);
      },
      match: /CaseController\.run \(pattern: case\.number\).*concrete DTO class \(got Number\)/,
    },
    {
      label: 'Boolean primitive metatype',
      pattern: 'case.boolean',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [Boolean]);
      },
      match: /CaseController\.run \(pattern: case\.boolean\).*concrete DTO class \(got Boolean\)/,
    },
    {
      label: 'Array metatype',
      pattern: 'case.array',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [Array]);
      },
      match: /CaseController\.run \(pattern: case\.array\).*concrete DTO class \(got Array\)/,
    },
    {
      label: '@Payload(field) property extraction form',
      pattern: 'case.property',
      setup(C) {
        parameter(Payload('field'), C, 'run', 0);
        paramTypes(C, 'run', [ValidDto]);
      },
      match: /CaseController\.run \(pattern: case\.property\).*@Payload\('field'\) property extraction is not allowed/,
    },
    {
      label: '@Payload("") empty-string property extraction form',
      pattern: 'case.emptyProp',
      setup(C) {
        parameter(Payload(''), C, 'run', 0);
        paramTypes(C, 'run', [ValidDto]);
      },
      match: /CaseController\.run \(pattern: case\.emptyProp\).*@Payload\(''\) property extraction is not allowed/,
    },
    {
      label: 'multiple @Payload() parameters',
      pattern: 'case.multiple',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        parameter(Payload(), C, 'run', 1);
        paramTypes(C, 'run', [ValidDto, ValidDto]);
      },
      match: /CaseController\.run \(pattern: case\.multiple\).*multiple @Payload\(\) parameters \(2\)/,
    },
    {
      label: 'DTO declaring reserved key user',
      pattern: 'case.reservedUser',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [ReservedUserDto]);
      },
      match: /CaseController\.run \(pattern: case\.reservedUser\).*reserved keys: user/,
    },
    {
      label: 'DTO declaring reserved key requestId',
      pattern: 'case.reservedReq',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [ReservedReqDto]);
      },
      match: /CaseController\.run \(pattern: case\.reservedReq\).*reserved keys: requestId/,
    },
    {
      label: 'DTO declaring reserved key idempotencyKey',
      pattern: 'case.reservedIdem',
      setup(C) {
        parameter(Payload(), C, 'run', 0);
        paramTypes(C, 'run', [ReservedIdemDto]);
      },
      match: /CaseController\.run \(pattern: case\.reservedIdem\).*reserved keys: idempotencyKey/,
    },
  ];

  for (const tc of cases) {
    class CaseController {
      run(_a, _b) {}
    }
    Controller()(CaseController);
    method(MessagePattern(tc.pattern), CaseController, 'run');
    tc.setup(CaseController);

    const issues = w.findGatewayRpcIssues([CaseController]);
    assert.equal(issues.length, 1, `Expected 1 issue for ${tc.label}`);
    assert.match(issues[0], tc.match, `Mismatch for ${tc.label}`);

    class App {}
    Module({
      imports: [w.GatewayRpcModule.forRoot()],
      controllers: [CaseController],
    })(App);
    await assert.rejects(
      NestFactory.createMicroservice(App, {
        transport: Transport.TCP,
        options: { host: '127.0.0.1', port: 0 },
        logger: false,
        abortOnError: false,
      }),
      tc.match,
    );
  }
});

test('B1 regression: hybrid app calling startAllMicroservices before parent init fails during NestFactory.create and never exposes invalid handler', async () => {
  let handlerCalled = false;
  class BadHybridController {
    bad(data) {
      handlerCalled = true;
      return data;
    }
  }
  Controller()(BadHybridController);
  method(MessagePattern('hybrid.bad'), BadHybridController, 'bad');
  parameter(Payload(), BadHybridController, 'bad', 0);
  paramTypes(BadHybridController, 'bad', [Object]);

  class BadHybridApp {}
  Module({
    imports: [w.GatewayRpcModule.forRoot()],
    controllers: [BadHybridController],
  })(BadHybridApp);

  let connected = false;
  let started = false;
  await assert.rejects(async () => {
    const app = await NestFactory.create(BadHybridApp, {
      logger: false,
      abortOnError: false,
    });
    connected = true;
    app.connectMicroservice({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port: 0 },
    });
    await app.startAllMicroservices();
    started = true;
  }, /BadHybridController\.bad \(pattern: hybrid\.bad\).*concrete DTO class \(got Object\)/);

  assert.equal(connected, false);
  assert.equal(started, false);
  assert.equal(handlerCalled, false);
});

test('S1 regression: dual-protocol handler (HTTP route + @MessagePattern on same method) fails at NestFactory.create', async () => {
  class InputDto {}
  IsString()(InputDto.prototype, 'name');

  const cases = [
    {
      label: '@Post + @MessagePattern with @Payload',
      pattern: 'dual.post',
      setup(C) {
        method(Post('dual'), C, 'handle');
        method(MessagePattern('dual.post'), C, 'handle');
        parameter(Payload(), C, 'handle', 0);
        paramTypes(C, 'handle', [InputDto]);
      },
    },
    {
      label: '@Get + @MessagePattern without @Payload',
      pattern: 'dual.get',
      setup(C) {
        method(Get('dual'), C, 'handle');
        method(MessagePattern('dual.get'), C, 'handle');
      },
    },
    {
      label: '@Sse + @MessagePattern without @Payload',
      pattern: 'dual.sse',
      setup(C) {
        method(Sse('dual'), C, 'handle');
        method(MessagePattern('dual.sse'), C, 'handle');
      },
    },
  ];

  for (const tc of cases) {
    class DualController {
      handle(input) {
        return input ?? 'ok';
      }
    }
    Controller()(DualController);
    tc.setup(DualController);

    const issues = w.findGatewayRpcIssues([DualController]);
    assert.equal(issues.length, 1, `Expected 1 issue for ${tc.label}`);
    assert.match(
      issues[0],
      new RegExp(
        `DualController\\.handle \\(pattern: ${tc.pattern.replace('.', '\\.')}\\).*dual-protocol handler is not allowed`,
      ),
    );

    class DualApp {}
    Module({
      imports: [w.GatewayRpcModule.forRoot()],
      controllers: [DualController],
    })(DualApp);

    await assert.rejects(
      NestFactory.create(DualApp, { logger: false, abortOnError: false }),
      /dual-protocol handler is not allowed/,
    );
  }
});

test('GatewayPayloadPipe matches parseGatewayInput, fails closed on invalid body metadata, and ignores non-body params', () => {
  class PatchDto {}
  w.RequireAtLeastOne('name', 'count')(PatchDto);
  w.OptionalField()(PatchDto.prototype, 'name');
  IsString()(PatchDto.prototype, 'name');
  w.OptionalField()(PatchDto.prototype, 'count');
  w.ToInt()(PatchDto.prototype, 'count');
  IsInt()(PatchDto.prototype, 'count');

  const pipe = new w.GatewayPayloadPipe();

  const parsed = pipe.transform(
    {
      name: 'ok',
      count: undefined,
      user: { sub: 'u1', iss: 'iss' },
      requestId: 'r1',
      idempotencyKey: 'k1',
    },
    { type: 'body', metatype: PatchDto },
  );
  assert.ok(parsed instanceof PatchDto);
  assert.deepEqual({ ...parsed }, { name: 'ok' });
  assert.equal(Object.hasOwn(parsed, 'count'), false);

  failValidation(
    () =>
      pipe.transform({ requestId: 'r1' }, { type: 'body', metatype: PatchDto }),
    ['count', 'name'],
    'At least one field is required',
  );
  failValidation(
    () =>
      pipe.transform(
        { name: 'ok', extra: 1 },
        { type: 'body', metatype: PatchDto },
      ),
    ['extra'],
  );
  failValidation(
    () =>
      pipe.transform(
        JSON.parse('{"name":"ok","__proto__":{},"constructor":{}}'),
        { type: 'body', metatype: PatchDto },
      ),
    ['__proto__', 'constructor'],
  );
  failValidation(
    () => pipe.transform(null, { type: 'body', metatype: PatchDto }),
    ['data'],
  );

  // Non-body types (custom decorators like CurrentActor/RequestId/IdempotencyKey, query, param) pass through untouched
  const raw = { anything: true, user: 'raw' };
  for (const type of ['custom', 'query', 'param']) {
    assert.equal(pipe.transform(raw, { type, metatype: PatchDto }), raw);
  }
  // Fail closed when invoked on body/@Payload metadata with non-concrete metatype or property extraction
  assert.throws(
    () => pipe.transform(raw, { type: 'body', metatype: Object }),
    /concrete DTO class \(got Object\)/,
  );
  assert.throws(
    () => pipe.transform(raw, { type: 'body', metatype: undefined }),
    /concrete DTO class \(got undefined\)/,
  );
  assert.throws(
    () =>
      pipe.transform(raw, { type: 'body', metatype: PatchDto, data: 'name' }),
    /@Payload\('name'\) property extraction is not allowed/,
  );
});

test('GatewayNoInputInterceptor rejects non-reserved fields and non-objects, passes HTTP context untouched', () => {
  const interceptor = new w.GatewayNoInputInterceptor();
  const next = { handle: () => of('ok') };
  const rpcCtx = (data) => ({
    getType: () => 'rpc',
    switchToRpc: () => ({ getData: () => data }),
  });

  let result;
  interceptor
    .intercept(
      rpcCtx({
        user: { sub: 'u', iss: 'i' },
        requestId: 'r',
        idempotencyKey: 'k',
      }),
      next,
    )
    .subscribe((v) => {
      result = v;
    });
  assert.equal(result, 'ok');

  for (const bad of [null, undefined, [], 'str', 42]) {
    failValidation(() => interceptor.intercept(rpcCtx(bad), next), ['data']);
  }
  failValidation(
    () =>
      interceptor.intercept(
        rpcCtx({ requestId: 'r', b: 1, a: 2 }),
        next,
      ),
    ['a', 'b'],
  );
  failValidation(
    () =>
      interceptor.intercept(
        rpcCtx(JSON.parse('{"requestId":"r","__proto__":1}')),
        next,
      ),
    ['__proto__'],
  );

  // HTTP context is ignored
  let httpResult;
  interceptor
    .intercept({ getType: () => 'http' }, next)
    .subscribe((v) => {
      httpResult = v;
    });
  assert.equal(httpResult, 'ok');
});

test('hybrid app: method-scoped RPC pipe and implicit no-input work without inheritAppConfig while HTTP routes stay unaffected', async () => {
  const listSpec = defineListSpec({
    sortable: {
      createdAt: { field: 'createdAt', type: 'date' },
      name: { field: 'name', type: 'string', maxLength: 100 },
    },
    defaultSort: { by: 'createdAt', order: 'desc' },
    limit: { default: 20, max: 100 },
    filters: ['status'],
    indexedShapes: [['status']],
  });

  class LegacyQuery extends w.PageQuery({ defaultLimit: 10, maxLimit: 50 }) {}
  class CursorQuery extends w.CursorPageQuery(listSpec) {}
  w.OptionalField()(CursorQuery.prototype, 'status');
  IsString()(CursorQuery.prototype, 'status');

  // HTTP DTO with intentionally reserved key & unvalidated field to prove method-scoped RPC pipe never runs on HTTP @Body()
  class HttpBodyDto {}

  const ErrorFilter = w.createGatewayErrorFilter({
    service: 'hybrid-test',
    map: () => undefined,
  });

  class HttpController {
    health() {
      return { status: 'ok' };
    }
    echo(body) {
      return { received: body };
    }
  }
  Controller()(HttpController);
  method(Get('health'), HttpController, 'health');
  method(Post('echo'), HttpController, 'echo');
  parameter(Body(), HttpController, 'echo', 0);
  paramTypes(HttpController, 'echo', [HttpBodyDto]);

  class RpcController {
    legacy(query, actor) {
      return {
        isInstance: query instanceof LegacyQuery,
        query: { ...query },
        actor: actor.userId,
      };
    }
    cursor(query) {
      return {
        isInstance: query instanceof CursorQuery,
        query: { ...query },
      };
    }
    ping(actor) {
      return { ok: true, actor: actor ? actor.userId : null };
    }
  }
  Controller()(RpcController);
  UseFilters(new ErrorFilter())(RpcController);
  method(MessagePattern('rpc.legacy'), RpcController, 'legacy');
  parameter(Payload(), RpcController, 'legacy', 0);
  parameter(w.CurrentActor(), RpcController, 'legacy', 1);
  paramTypes(RpcController, 'legacy', [LegacyQuery, Object]);

  method(MessagePattern('rpc.cursor'), RpcController, 'cursor');
  parameter(Payload(), RpcController, 'cursor', 0);
  paramTypes(RpcController, 'cursor', [CursorQuery]);

  method(MessagePattern('rpc.ping'), RpcController, 'ping');
  parameter(w.CurrentActor({ optional: true }), RpcController, 'ping', 0);
  paramTypes(RpcController, 'ping', [Object]);

  // Scoped RPC controller to verify runtime pipe + implicit no-input on Scope.REQUEST
  class ScopedRpcController {
    scopedCursor(query) {
      return { limit: query.limit, sort: query.sort };
    }
    scopedEmpty() {
      return { scoped: true };
    }
  }
  Controller({ scope: Scope.REQUEST })(ScopedRpcController);
  UseFilters(new ErrorFilter())(ScopedRpcController);
  method(
    MessagePattern('rpc.scoped.cursor'),
    ScopedRpcController,
    'scopedCursor',
  );
  parameter(Payload(), ScopedRpcController, 'scopedCursor', 0);
  paramTypes(ScopedRpcController, 'scopedCursor', [CursorQuery]);
  method(MessagePattern('rpc.scoped.empty'), ScopedRpcController, 'scopedEmpty');

  class HybridApp {}
  Module({
    imports: [w.GatewayRpcModule.forRoot()],
    controllers: [HttpController, RpcController, ScopedRpcController],
  })(HybridApp);

  // Deliberately mirrors service main.ts: connectMicroservice WITHOUT inheritAppConfig!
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
    // 1. HTTP GET /health works
    const healthRes = await fetch(`http://127.0.0.1:${httpPort}/health`);
    assert.equal(healthRes.status, 200);
    assert.deepEqual(JSON.parse(await healthRes.text()), { status: 'ok' });

    // 2. HTTP POST /echo with reserved keys and arbitrary fields is NOT touched by GatewayPayloadPipe
    const echoPayload = {
      user: 'not-gateway',
      requestId: 123,
      extra: 'allowed',
    };
    const echoRes = await fetch(`http://127.0.0.1:${httpPort}/echo`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify(echoPayload),
    });
    assert.equal(echoRes.status, 201);
    assert.deepEqual(JSON.parse(await echoRes.text()), { received: echoPayload });

    // 3. RPC PageQuery works with @Payload()
    assert.deepEqual(
      await send('rpc.legacy', {
        page: '2',
        limit: '25',
        user: { sub: 'u-1', iss: 'iss' },
        requestId: 'r-1',
      }),
      { isInstance: true, query: { page: 2, limit: 25 }, actor: 'u-1' },
    );
    await assert.rejects(
      send('rpc.legacy', {
        page: '0',
        extra: 'bad',
        user: { sub: 'u-1', iss: 'iss' },
        requestId: 'r-1',
      }),
      (e) =>
        e.statusCode === 400 &&
        e.code === 'VALIDATION_ERROR' &&
        assert.deepEqual(e.details.fields, ['extra', 'page']) === undefined,
    );

    // 4. RPC CursorPageQuery works with @Payload()
    assert.deepEqual(
      await send('rpc.cursor', {
        sort: 'name',
        order: 'asc',
        limit: '30',
        status: 'active',
        requestId: 'r-2',
      }),
      {
        isInstance: true,
        query: { sort: 'name', order: 'asc', limit: 30, status: 'active' },
      },
    );
    await assert.rejects(
      send('rpc.cursor', { page: '1', requestId: 'r-2' }),
      (e) =>
        e.statusCode === 400 &&
        e.code === 'VALIDATION_ERROR' &&
        assert.deepEqual(e.details.fields, ['page']) === undefined,
    );

    // 5. Implicit no-input works on RPC handler without @Payload()
    assert.deepEqual(await send('rpc.ping', { requestId: 'r-3' }), {
      ok: true,
      actor: null,
    });
    await assert.rejects(
      send('rpc.ping', { requestId: 'r-3', rogue: 1 }),
      (e) =>
        e.statusCode === 400 &&
        e.code === 'VALIDATION_ERROR' &&
        assert.deepEqual(e.details.fields, ['rogue']) === undefined,
    );

    // 6. Request-scoped RPC controller works for both @Payload() and implicit no-input
    assert.deepEqual(
      await send('rpc.scoped.cursor', { limit: '15', requestId: 'r-4' }),
      { limit: 15, sort: 'createdAt' },
    );
    await assert.rejects(
      send('rpc.scoped.empty', { requestId: 'r-5', nope: true }),
      (e) =>
        e.statusCode === 400 &&
        e.code === 'VALIDATION_ERROR' &&
        assert.deepEqual(e.details.fields, ['nope']) === undefined,
    );
  } finally {
    client.close();
    await app.close();
  }
});

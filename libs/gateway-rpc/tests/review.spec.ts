require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const { execFileSync } = require('node:child_process');
const { IsString, ValidateNested, Allow } = require('class-validator');
const { Type } = require('class-transformer');
const { Controller, Module, Scope } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const { MessagePattern, Payload, Transport } = require('@nestjs/microservices');
const root = require('../src');
const w = require('../src/worker');
const fail = (fn, fields) =>
  assert.throws(
    fn,
    (e) =>
      e.statusCode === 400 &&
      e.code === 'VALIDATION_ERROR' &&
      assert.deepEqual(e.details.fields, fields) === undefined,
  );
const method = (decorator, cls, name) =>
  decorator(
    cls.prototype,
    name,
    Object.getOwnPropertyDescriptor(cls.prototype, name),
  );

test('root entry loads without worker dependencies', () => {
  const script = `const Module = require('node:module'); const original = Module._load; Module._load = function(name, ...args) { if (/^(?:@nestjs\\/|class-validator|class-transformer)/.test(name)) throw new Error('Forbidden import: ' + name); return original.call(this, name, ...args); }; const api = require(${JSON.stringify(require.resolve('../src'))}); if (typeof api.buildGatewayData !== 'function') throw new Error('Missing root API');`;
  const mapper = require('@lib-infrastructure/jest-preset').sourceModuleNameMapper();
  const bootstrap = `const ts = require(${JSON.stringify(require.resolve('typescript'))}); const fs = require('node:fs'); const M = require('node:module'); const resolve = M._resolveFilename; const mappings = ${JSON.stringify(mapper)}; M._resolveFilename = function(name, ...args) { const entry = Object.entries(mappings).find(([key]) => new RegExp(key).test(name)); return resolve.call(this, entry ? entry[1] : name, ...args); }; M._extensions['.ts'] = function(module, filename) { const output = ts.transpileModule(fs.readFileSync(filename, 'utf8'), { compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2022, esModuleInterop: true } }).outputText; module._compile(output, filename); };`;
  execFileSync(process.execPath, ['-e', bootstrap + script]);
});

test('undefined is absent, null is invalid with OptionalField and nested validation', () => {
  class Child {}
  IsString()(Child.prototype, 'name');
  class Parent {}
  w.OptionalField()(Parent.prototype, 'child');
  ValidateNested()(Parent.prototype, 'child');
  Type(() => Child)(Parent.prototype, 'child');
  fail(() => w.parseGatewayInput(Parent, { child: null }), ['child']);
  assert.deepEqual(
    { ...w.parseGatewayInput(Parent, { child: undefined }) },
    {},
  );
  assert.deepEqual({ ...w.parseGatewayInput(Parent, {}) }, {});
  fail(
    () => w.parseGatewayInput(Parent, { child: { name: null } }),
    ['child.name'],
  );
});

test('unsafe paths share gateway and worker scanning and arrays remain dense', () => {
  const body = JSON.parse(
    '{"nested":{"__proto__":1},"items":[{"constructor":2}]}',
  );
  const expected = ['items.0.constructor', 'nested.__proto__'];
  fail(() => root.buildGatewayData({ body, requestId: 'r' }), expected);
  class Input {}
  Allow()(Input.prototype, 'items');
  fail(() => w.parseGatewayInput(Input, body), expected);
  const parsed = w.parseGatewayInput(Input, {
    items: [undefined, 'a', { absent: undefined }],
  });
  assert.equal(0 in parsed.items, true);
  assert.deepEqual(parsed.items, [undefined, 'a', {}]);
});

test('spec issues explain all causes', () => {
  assert.deepEqual(
    root.findSpecNameIssues({
      path: ['x', 'user'],
      query: ['x', 'user'],
      body: ['constructor'],
    }),
    [
      { field: 'constructor', reason: 'unsafe' },
      { field: 'user', reason: 'collision' },
      { field: 'user', reason: 'reserved' },
      { field: 'x', reason: 'collision' },
    ],
  );
});

test('unsafe numeric strings fail and pagination options fail immediately', () => {
  const Legacy = w.PageQuery({ defaultLimit: 10, maxLimit: 100 });
  fail(
    () => w.parseGatewayInput(Legacy, { page: '99999999999999999999999' }),
    ['page'],
  );
  for (const options of [
    { defaultLimit: 0, maxLimit: 1 },
    { defaultLimit: 10, maxLimit: 1 },
    { defaultLimit: 1.2, maxLimit: 10 },
    { defaultLimit: 1, maxLimit: 2.2 },
    { defaultLimit: NaN, maxLimit: 10 },
  ])
    assert.throws(() => w.PageQuery(options), /Invalid PageQuery/);

  const { defineListSpec, PaginationError } = require('@lib-infrastructure/pagination');
  const spec = defineListSpec({
    sortable: { createdAt: { field: 'createdAt', type: 'date' } },
    defaultSort: { by: 'createdAt', order: 'desc' },
    limit: { default: 10, max: 100 },
  });
  const Query = w.CursorPageQuery(spec);
  fail(
    () => w.parseGatewayInput(Query, { limit: '99999999999999999999999' }),
    ['limit'],
  );
  for (const invalidSpec of [
    null,
    {},
    { defaultLimit: 10, maxLimit: 100 },
    { sortable: {}, defaultSort: { by: 'x', order: 'asc' }, limit: { default: 1, max: 10 } },
    { sortable: { a: { field: 'a', type: 'number' } }, defaultSort: { by: 'a', order: 'asc' }, limit: { default: 10, max: 1 } },
    { sortable: { a: { field: 'a', type: 'date', nullable: true } }, defaultSort: { by: 'a', order: 'asc' }, limit: { default: 1, max: 10 } },
    { sortable: { a: { field: 'a', type: 'string' } }, defaultSort: { by: 'a', order: 'asc' }, limit: { default: 1, max: 10 } },
  ])
    assert.throws(() => w.CursorPageQuery(invalidSpec), PaginationError);
});

test('DTO declaration checks are cached', () => {
  let constructed = 0;
  class Input {
    constructor() {
      constructed++;
    }
  }
  IsString()(Input.prototype, 'name');
  w.parseGatewayInput(Input, { name: 'one' });
  w.parseGatewayInput(Input, { name: 'two' });
  assert.equal(constructed, 3); // once for boot validation, once per transformed instance
});

test('handler scan accepts constructors and instances and reports invalid @Payload', () => {
  class Bad {
    run(_input) {}
  }
  method(MessagePattern('bad-payload'), Bad, 'run');
  Payload()(Bad.prototype, 'run', 0);
  Reflect.defineMetadata('design:paramtypes', [Object], Bad.prototype, 'run');
  assert.equal(w.findGatewayRpcIssues([Bad]).length, 1);
  assert.equal(w.findGatewayRpcIssues([new Bad()]).length, 1);
  assert.match(w.findGatewayRpcIssues([Bad])[0], /Bad\.run.*bad-payload/);
});

for (const scope of [Scope.REQUEST, Scope.TRANSIENT])
  test(`boot detects invalid @Payload on scoped controller ${scope}`, async () => {
    class Scoped {
      run(_input) {}
    }
    Controller({ scope })(Scoped);
    method(MessagePattern(`scoped-${scope}`), Scoped, 'run');
    Payload()(Scoped.prototype, 'run', 0);
    Reflect.defineMetadata(
      'design:paramtypes',
      [Object],
      Scoped.prototype,
      'run',
    );
    class App {}
    Module({ imports: [w.GatewayRpcModule.forRoot()], controllers: [Scoped] })(
      App,
    );
    await assert.rejects(
      NestFactory.createMicroservice(App, {
        transport: Transport.TCP,
        options: { port: 0 },
        logger: false,
        abortOnError: false,
      }),
      new RegExp(`scoped-${scope}`),
    );
  });

test('filter strips extras from RpcException and service map payloads', async () => {
  const { RpcException } = require('@nestjs/microservices');
  const { firstValueFrom } = require('rxjs');
  const host = {
    switchToRpc: () => ({ getData: () => ({}), getContext: () => ({}) }),
  };
  const payload = {
    statusCode: 409,
    code: 'CONFLICT',
    message: 'Conflict',
    details: { field: 'x' },
    stack: 'secret',
    cause: 'secret',
  };
  const Filter = w.createGatewayErrorFilter({
    service: 'test',
    map: () => payload,
  });
  const warn = console.warn;
  console.warn = () => {};
  try {
    for (const error of [new RpcException(payload), new Error('mapped')])
      await assert.rejects(
        firstValueFrom(new Filter().catch(error, host)),
        (e) =>
          assert.deepEqual(e, {
            statusCode: 409,
            code: 'CONFLICT',
            message: 'Conflict',
            details: { field: 'x' },
          }) === undefined,
      );
  } finally {
    console.warn = warn;
  }
});

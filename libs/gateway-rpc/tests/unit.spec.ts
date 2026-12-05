require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const { IsString, IsInt, ValidateNested, IsArray } = require('class-validator');
const { Type } = require('class-transformer');
const lib = { ...require('../src'), ...require('../src/worker') };
const {
  buildGatewayData,
  parseGatewayInput: parse,
  GatewayInputError,
  findSpecNameIssues,
  OptionalField,
  IsNonBlank,
  IsIsoDate,
  IsUuidV4,
  ToInt,
  ToArray,
  RequireAtLeastOne,
  PageQuery,
  CursorPageQuery,
  statusFromTable,
} = lib;
const fail = (fn, fields, message = 'Invalid input fields') =>
  assert.throws(
    fn,
    (e) =>
      e instanceof GatewayInputError &&
      e.statusCode === 400 &&
      e.code === 'VALIDATION_ERROR' &&
      e.message === message &&
      assert.deepEqual(e.details.fields, fields) === undefined,
  );
test('build data rejects invalid bodies, collisions, reserved and unsafe keys without mutation', () => {
  for (const body of [null, [], 2, 'x'])
    fail(() => buildGatewayData({ body, requestId: 'r' }), ['body']);
  const params = { id: 1 },
    query = { q: 2 },
    body = { title: 'x' };
  assert.deepEqual(
    buildGatewayData({
      params,
      query,
      body,
      requestId: 'r',
      user: { sub: 's', iss: 'i' },
      idempotencyKey: 'k',
    }),
    {
      id: 1,
      q: 2,
      title: 'x',
      user: { sub: 's', iss: 'i' },
      requestId: 'r',
      idempotencyKey: 'k',
    },
  );
  assert.deepEqual(
    [params, query, body],
    [{ id: 1 }, { q: 2 }, { title: 'x' }],
  );
  fail(
    () =>
      buildGatewayData({
        params: { x: 1, user: 'bad' },
        query: { x: 2, requestId: 'bad' },
        body: JSON.parse(
          '{"__proto__":1,"constructor":2,"prototype":3,"idempotencyKey":4}',
        ),
        requestId: 'r',
      }),
    [
      '__proto__',
      'constructor',
      'idempotencyKey',
      'prototype',
      'requestId',
      'user',
      'x',
    ],
  );
  assert.deepEqual(
    findSpecNameIssues({
      path: ['a', 'user'],
      query: ['a'],
      body: ['prototype'],
    }),
    [
      { field: 'a', reason: 'collision' },
      { field: 'prototype', reason: 'unsafe' },
      { field: 'user', reason: 'reserved' },
    ],
  );
});
class Nested {}
IsString()(Nested.prototype, 'name');
class Dto {
  constructor() {
    this.defaulted = 'yes';
    this.optional = undefined;
  }
}
IsString()(Dto.prototype, 'defaulted');
OptionalField()(Dto.prototype, 'optional');
IsString()(Dto.prototype, 'optional');
ValidateNested()(Dto.prototype, 'nested');
Type(() => Nested)(Dto.prototype, 'nested');
ToInt()(Dto.prototype, 'count');
IsInt()(Dto.prototype, 'count');
ToArray()(Dto.prototype, 'tags');
IsArray()(Dto.prototype, 'tags');
test('parse handles nested validation, transformations, unknowns, defaults and undefined', () => {
  const input = {
    nested: { name: 'n' },
    count: '3',
    tags: 'x',
    user: { sub: 'x' },
    requestId: 'r',
  };
  const dto = parse(Dto, input);
  assert.equal(dto.defaulted, 'yes');
  assert.equal(dto.count, 3);
  assert.deepEqual(dto.tags, ['x']);
  assert.equal(Object.hasOwn(dto, 'optional'), false);
  fail(
    () =>
      parse(Dto, {
        nested: { name: 1, extra: 1 },
        count: 'x',
        tags: 2,
        extra: 1,
      }),
    ['count', 'extra', 'nested.extra', 'nested.name', 'tags'],
  );
  assert.equal(
    Object.hasOwn(
      parse(Dto, {
        nested: { name: 'x' },
        count: 1,
        tags: [],
        optional: undefined,
      }),
      'optional',
    ),
    false,
  );
  fail(
    () =>
      parse(Dto, { nested: { name: 'x' }, count: 1, tags: [], optional: null }),
    ['optional'],
  );
  fail(
    () => parse(Dto, JSON.parse('{"nested":{"__proto__":{}}}')),
    ['nested.__proto__'],
  );
  class Bad {}
  IsString()(Bad.prototype, 'requestId');
  assert.throws(() => parse(Bad, {}), /reserved/);
  class Empty {}
  fail(() => parse(Empty, { x: 1 }), ['x']);
});
test('custom validators and at least one field', () => {
  class Patch {}
  RequireAtLeastOne('name', 'date', 'id')(Patch);
  for (const key of ['name', 'date', 'id'])
    OptionalField()(Patch.prototype, key);
  IsNonBlank()(Patch.prototype, 'name');
  IsIsoDate()(Patch.prototype, 'date');
  IsUuidV4()(Patch.prototype, 'id');
  fail(
    () => parse(Patch, {}),
    ['date', 'id', 'name'],
    'At least one field is required',
  );
  fail(
    () => parse(Patch, { name: '  ', date: '2023-02-29', id: 'x' }),
    ['date', 'id', 'name'],
  );
  assert.equal(parse(Patch, { date: '2024-02-29' }).date, '2024-02-29');
  assert.equal(
    parse(Patch, { id: 'b7ff7c45-6704-4d14-a009-bf6b65d888c1' }).id,
    'b7ff7c45-6704-4d14-a009-bf6b65d888c1',
  );
});
test('pagination and status table', () => {
  class LegacyQuery extends PageQuery({ defaultLimit: 20, maxLimit: 100 }) {}
  assert.deepEqual({ ...parse(LegacyQuery, {}) }, { page: 1, limit: 20 });
  assert.deepEqual(
    { ...parse(LegacyQuery, { page: '2', limit: '40' }) },
    { page: 2, limit: 40 },
  );
  fail(() => parse(LegacyQuery, { page: '0', limit: '101' }), ['limit', 'page']);

  const { defineListSpec } = require('@lib-infrastructure/pagination');
  const spec = defineListSpec({
    sortable: {
      createdAt: { field: 'createdAt', type: 'date' },
      name: { field: 'name', type: 'string', maxLength: 100 },
    },
    defaultSort: { by: 'createdAt', order: 'desc' },
    limit: { default: 20, max: 100 },
    filters: ['status'],
    indexedShapes: [['status']],
  });
  class Query extends CursorPageQuery(spec) {}
  assert.deepEqual(
    { ...parse(Query, {}) },
    { sort: 'createdAt', order: 'desc', limit: 20 },
  );
  const longCursor = 'a'.repeat(spec.maxCursorLength);
  assert.deepEqual(
    {
      ...parse(Query, {
        sort: 'name',
        order: 'asc',
        limit: '40',
        cursor: longCursor,
      }),
    },
    { sort: 'name', order: 'asc', limit: 40, cursor: longCursor },
  );
  const anchorUuid = 'b7ff7c45-6704-4d14-a009-bf6b65d888c1';
  assert.deepEqual(
    { ...parse(Query, { anchor: anchorUuid, limit: '10' }) },
    { sort: 'createdAt', order: 'desc', limit: 10, anchor: anchorUuid },
  );
  fail(() => parse(Query, { page: '1' }), ['page']);
  fail(() => parse(Query, { sort: 'unknown', order: 'sideways', limit: '101' }), [
    'limit',
    'order',
    'sort',
  ]);
  fail(() => parse(Query, { limit: '0' }), ['limit']);
  fail(() => parse(Query, { cursor: 'bad+char=' }), ['cursor']);
  fail(() => parse(Query, { cursor: 'a'.repeat(spec.maxCursorLength + 1) }), [
    'cursor',
  ]);
  fail(() => parse(Query, { anchor: 'not-a-uuid' }), ['anchor']);
  fail(() => parse(Query, { cursor: 'eyJ2IjoxfQ', anchor: anchorUuid }), [
    'anchor',
    'cursor',
  ]);
  const status = statusFromTable({ MISSING: 404 });
  assert.equal(status('MISSING'), 404);
  assert.equal(status('other'), 500);
  assert.equal(statusFromTable({}, 409)('x'), 409);
});
test('nested undefined is removed while nested defaults survive', () => {
  class Child {
    constructor() {
      this.note = undefined;
      this.defaulted = 'default';
    }
  }
  OptionalField()(Child.prototype, 'note');
  IsString()(Child.prototype, 'note');
  IsString()(Child.prototype, 'defaulted');
  class Parent {}
  ValidateNested()(Parent.prototype, 'child');
  Type(() => Child)(Parent.prototype, 'child');
  const result = parse(Parent, { child: {} });
  assert.equal(Object.hasOwn(result.child, 'note'), false);
  assert.equal(result.child.defaulted, 'default');
  assert.equal(
    Object.hasOwn(parse(Parent, { child: { note: undefined } }).child, 'note'),
    false,
  );
});
test('filter maps valid errors and rejects invalid map payloads', async () => {
  const { firstValueFrom } = require('rxjs');
  const { RpcException } = require('@nestjs/microservices');
  const host = {
    switchToRpc: () => ({
      getData: () => ({ requestId: 'r', user: { sub: 's' } }),
      getContext: () => ({ getPattern: () => 'op' }),
    }),
  };
  const oldWarn = console.warn;
  const logs = [];
  console.warn = (line) => logs.push(JSON.parse(line));
  try {
    const Filter = lib.createGatewayErrorFilter({
      service: 'sample',
      map: (e) =>
        e === 'mapped'
          ? { statusCode: 404, code: 'MISSING', message: 'missing' }
          : { statusCode: 200, code: '', message: 'secret' },
    });
    const filter = new Filter();
    await assert.rejects(
      firstValueFrom(filter.catch('mapped', host)),
      (e) => e.statusCode === 404 && e.code === 'MISSING',
    );
    await assert.rejects(
      firstValueFrom(
        filter.catch(
          new RpcException({ statusCode: 403, code: 'NO', message: 'no' }),
          host,
        ),
      ),
      (e) => e.statusCode === 403 && e.code === 'NO',
    );
    await assert.rejects(
      firstValueFrom(filter.catch('bad', host)),
      (e) => e.statusCode === 500 && e.message === 'Internal sample error',
    );
    const { PaginationError } = require('@lib-infrastructure/pagination');
    await assert.rejects(
      firstValueFrom(
        filter.catch(
          new PaginationError('CURSOR_MISMATCH', 'Cursor filter mismatch'),
          host,
        ),
      ),
      (e) =>
        e.statusCode === 400 &&
        e.code === 'VALIDATION_ERROR' &&
        e.message === 'Cursor filter mismatch' &&
        e.details?.reason === 'CURSOR_MISMATCH',
    );
    await assert.rejects(
      firstValueFrom(
        filter.catch(
          new PaginationError('INVALID_SPEC', 'Sort field "name" is null on doc-secret-123'),
          host,
        ),
      ),
      (e) =>
        e.statusCode === 500 &&
        e.code === 'INTERNAL_ERROR' &&
        e.message === 'Internal sample error' &&
        !JSON.stringify(e).includes('doc-secret-123'),
    );
    assert.deepEqual(logs[0], {
      requestId: 'r',
      actor: 's',
      operation: 'op',
      status: 404,
      code: 'MISSING',
    });
  } finally {
    console.warn = oldWarn;
  }
});

test('a field without validation decorators is rejected', () => {
  class Partial {}
  IsString()(Partial.prototype, 'valid');
  fail(() => parse(Partial, { valid: 'x', unvalidated: 'x' }), ['unvalidated']);
});

test('build checks every source and pair of collisions, preserving undefined', () => {
  for (const source of ['params', 'query', 'body']) {
    for (const key of [
      ...lib.RESERVED_KEYS,
      '__proto__',
      'constructor',
      'prototype',
    ]) {
      fail(
        () =>
          buildGatewayData({
            [source]: { [key]: 'client' },
            requestId: 'gateway',
          }),
        [key],
      );
    }
  }
  for (const [a, b] of [
    ['params', 'query'],
    ['params', 'body'],
    ['query', 'body'],
  ]) {
    fail(
      () =>
        buildGatewayData({
          [a]: { id: '1' },
          [b]: { id: '2' },
          requestId: 'r',
        }),
      ['id'],
    );
  }
  const result = buildGatewayData({
    body: { absent: undefined },
    requestId: 'r',
  });
  assert.equal(Object.getPrototypeOf(result), Object.prototype);
  assert.equal(Object.hasOwn(result, 'absent'), true);
  assert.deepEqual(
    findSpecNameIssues({ path: [], query: ['q'], body: ['b'] }),
    [],
  );
});

test('parse rejects non-objects and proto keys; strips allowed own undefined recursively', () => {
  for (const value of [null, undefined, [], 1, 'input'])
    fail(() => parse(Dto, value), ['data']);
  for (const key of ['__proto__', 'constructor', 'prototype'])
    fail(() => parse(Dto, { [key]: 'bad' }), [key]);
  const { Allow } = require('class-validator');
  class Child {}
  Allow()(Child.prototype, 'value');
  class Parent {}
  Allow()(Parent.prototype, 'value');
  ValidateNested()(Parent.prototype, 'child');
  Type(() => Child)(Parent.prototype, 'child');
  const input = { value: undefined, child: { value: undefined } };
  const result = parse(Parent, input);
  assert.equal(Object.hasOwn(result, 'value'), false);
  assert.equal(Object.hasOwn(result.child, 'value'), false);
  assert.equal(Object.hasOwn(input.child, 'value'), true);
  for (const key of lib.RESERVED_KEYS) {
    class Reserved {}
    IsString()(Reserved.prototype, key);
    assert.throws(() => parse(Reserved, {}), /reserved keys/);
  }
});

test('transforms preserve numeric and array input; reject non-integer strings', () => {
  class Query {}
  ToInt()(Query.prototype, 'count');
  IsInt()(Query.prototype, 'count');
  ToArray()(Query.prototype, 'tags');
  IsArray()(Query.prototype, 'tags');
  assert.deepEqual(
    { ...parse(Query, { count: 2, tags: ['a', 'b'] }) },
    { count: 2, tags: ['a', 'b'] },
  );
  for (const count of ['1.2', 'abc', '', null])
    fail(() => parse(Query, { count, tags: [] }), ['count']);
  class DateInput {}
  IsIsoDate()(DateInput.prototype, 'date');
  for (const date of [
    '2026-02-30',
    '2024-13-01',
    '2024-04-31',
    '2024-1-01',
    '2024-01-01T00:00:00Z',
    null,
  ])
    fail(() => parse(DateInput, { date }), ['date']);
  class Text {}
  IsNonBlank()(Text.prototype, 'text');
  assert.equal(parse(Text, { text: 'yes' }).text, 'yes');
});

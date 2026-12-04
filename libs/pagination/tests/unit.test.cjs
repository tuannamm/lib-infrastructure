const { describe, it } = require('node:test');
const assert = require('node:assert/strict');
const {
  PaginationError,
  defineListSpec,
  resolvePageRequest,
  computeFilterHash,
  encodeCursor,
  parseCursor,
  decodeCursor,
  buildSeekPredicate,
  getFieldValue,
  CURSOR_VERSION,
  ABSOLUTE_MAX_CURSOR_LENGTH,
} = require('../dist');

function createTaskSpec() {
  return defineListSpec({
    sortable: {
      number: { field: 'number', type: 'number' },
      createdAt: { field: 'createdAt', type: 'date' },
      title: {
        field: 'title',
        type: 'string',
        maxLength: 100,
        collation: { locale: 'vi', strength: 2 },
      },
    },
    defaultSort: { by: 'number', order: 'desc' },
    limit: { default: 20, max: 100 },
    filters: ['projectId', 'status', 'assigneeId'],
    indexedShapes: [
      ['projectId'],
      ['projectId', 'status'],
      ['assigneeId', 'status'],
    ],
  });
}

function assertPaginationError(fn, expectedReason) {
  assert.throws(fn, (err) => {
    assert.ok(err instanceof Error);
    assert.ok(err instanceof PaginationError);
    assert.equal(err.code, 'VALIDATION_ERROR');
    assert.equal(err.reason, expectedReason);
    return true;
  });
}

describe('defineListSpec', () => {
  it('normalizes, computes maxCursorLength, and deeply freezes a valid spec', () => {
    const spec = createTaskSpec();
    assert.equal(spec.defaultSort.by, 'number');
    assert.equal(spec.defaultSort.order, 'desc');
    assert.equal(spec.limit.default, 20);
    assert.equal(spec.limit.max, 100);
    assert.ok(spec.maxCursorLength > 512 && spec.maxCursorLength <= ABSOLUTE_MAX_CURSOR_LENGTH);
    assert.deepEqual(spec.filters, ['projectId', 'status', 'assigneeId']);
    assert.deepEqual(spec.indexedShapes, [
      ['projectId'],
      ['projectId', 'status'],
      ['assigneeId', 'status'],
    ]);
    assert.equal(Object.isFrozen(spec), true);
    assert.equal(Object.isFrozen(spec.sortable), true);
    assert.equal(Object.isFrozen(spec.sortable.title), true);
    assert.equal(Object.isFrozen(spec.sortable.title.collation), true);
    assert.equal(Object.isFrozen(spec.filters), true);
    assert.equal(Object.isFrozen(spec.indexedShapes), true);
    assert.equal(Object.isFrozen(spec.indexedShapes[0]), true);
  });

  it('rejects empty sortable or missing defaultSort in sortable', () => {
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: {},
          defaultSort: { by: 'id', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: { createdAt: { field: 'createdAt', type: 'date' } },
          defaultSort: { by: 'missing', order: 'desc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
  });

  it('rejects nullable sortable columns (D8)', () => {
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: {
            dueDate: { field: 'dueDate', type: 'date', nullable: true },
          },
          defaultSort: { by: 'dueDate', order: 'desc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
  });

  it('requires positive integer maxLength on string columns and enforces 4096 ceiling (B2)', () => {
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: { name: { field: 'name', type: 'string' } },
          defaultSort: { by: 'name', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: { name: { field: 'name', type: 'string', maxLength: 0 } },
          defaultSort: { by: 'name', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: { num: { field: 'num', type: 'number', maxLength: 10 } },
          defaultSort: { by: 'num', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: {
            huge: { field: 'huge', type: 'string', maxLength: 1000 },
          },
          defaultSort: { by: 'huge', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
  });

  it('rejects collation on non-string columns, invalid values, and unknown properties (N3)', () => {
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: {
            number: {
              field: 'number',
              type: 'number',
              collation: { locale: 'en' },
            },
          },
          defaultSort: { by: 'number', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: {
            title: {
              field: 'title',
              type: 'string',
              maxLength: 50,
              collation: { locale: 'vi', strength: 9 },
            },
          },
          defaultSort: { by: 'title', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: {
            title: {
              field: 'title',
              type: 'string',
              maxLength: 50,
              collation: { locale: 'vi', strenght: 2 },
            },
          },
          defaultSort: { by: 'title', order: 'asc' },
          limit: { default: 10, max: 50 },
        }),
      'INVALID_SPEC',
    );
  });

  it('rejects invalid limit bounds and undeclared indexedShapes filters', () => {
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: { n: { field: 'n', type: 'number' } },
          defaultSort: { by: 'n', order: 'asc' },
          limit: { default: 50, max: 20 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: { n: { field: 'n', type: 'number' } },
          defaultSort: { by: 'n', order: 'asc' },
          limit: { default: 0, max: 20 },
        }),
      'INVALID_SPEC',
    );
    assertPaginationError(
      () =>
        defineListSpec({
          sortable: { n: { field: 'n', type: 'number' } },
          defaultSort: { by: 'n', order: 'asc' },
          limit: { default: 10, max: 20 },
          filters: ['status'],
          indexedShapes: [['unknown']],
        }),
      'INVALID_SPEC',
    );
  });

  it('validates optional list name and rejects invalid names', () => {
    const named = defineListSpec({
      name: 'projects',
      sortable: { createdAt: { field: 'createdAt', type: 'date' } },
      defaultSort: { by: 'createdAt', order: 'desc' },
      limit: { default: 10, max: 50 },
    });
    assert.equal(named.name, 'projects');

    for (const badName of ['', '  ', ' projects', 123, 'a\0b']) {
      assertPaginationError(
        () =>
          defineListSpec({
            name: badName,
            sortable: { createdAt: { field: 'createdAt', type: 'date' } },
            defaultSort: { by: 'createdAt', order: 'desc' },
            limit: { default: 10, max: 50 },
          }),
        'INVALID_SPEC',
      );
    }
  });

  it('allows empty shape [] in indexedShapes for unfiltered queries', () => {
    const spec = defineListSpec({
      sortable: { createdAt: { field: 'createdAt', type: 'date' } },
      defaultSort: { by: 'createdAt', order: 'desc' },
      limit: { default: 20, max: 100 },
      filters: ['status'],
      indexedShapes: [[], ['status']],
    });
    assert.deepEqual(spec.indexedShapes, [[], ['status']]);
  });
});

describe('resolvePageRequest', () => {
  const spec = createTaskSpec();

  it('applies defaults when request fields are omitted', () => {
    const resolved = resolvePageRequest(spec, {});
    assert.equal(resolved.sortKey, 'number');
    assert.equal(resolved.order, 'desc');
    assert.equal(resolved.limit, 20);
    assert.equal(resolved.cursor, undefined);
    assert.equal(resolved.anchor, undefined);
  });

  it('rejects cursor and anchor specified together', () => {
    assertPaginationError(
      () => resolvePageRequest(spec, { cursor: 'abc', anchor: 'id-1' }),
      'CURSOR_AND_ANCHOR',
    );
  });

  it('rejects disallowed sort or order', () => {
    assertPaginationError(
      () => resolvePageRequest(spec, { sort: 'unknown' }),
      'INVALID_SORT',
    );
    assertPaginationError(
      () => resolvePageRequest(spec, { order: 'sideways' }),
      'INVALID_SORT',
    );
  });

  it('rejects out-of-range or non-integer limits', () => {
    assertPaginationError(
      () => resolvePageRequest(spec, { limit: 0 }),
      'INVALID_LIMIT',
    );
    assertPaginationError(
      () => resolvePageRequest(spec, { limit: 101 }),
      'INVALID_LIMIT',
    );
    assertPaginationError(
      () => resolvePageRequest(spec, { limit: 1.5 }),
      'INVALID_LIMIT',
    );
  });
});

describe('computeFilterHash', () => {
  it('is stable across key ordering and omits undefined values', () => {
    const h1 = computeFilterHash({ a: 1, b: 'two', c: undefined });
    const h2 = computeFilterHash({ b: 'two', a: 1 });
    assert.equal(h1, h2);
    assert.equal(computeFilterHash({}), computeFilterHash(undefined));
    assert.equal(
      computeFilterHash({ nested: { z: 1, a: 2 } }),
      computeFilterHash({ nested: { a: 2, z: 1 } }),
    );
  });

  it('distinguishes values, types, nulls, dates, and regexes', () => {
    assert.notEqual(computeFilterHash({ a: 1 }), computeFilterHash({ a: '1' }));
    assert.notEqual(computeFilterHash({ a: null }), computeFilterHash({}));
    assert.notEqual(
      computeFilterHash({ d: new Date('2026-01-01T00:00:00.000Z') }),
      computeFilterHash({ d: '2026-01-01T00:00:00.000Z' }),
    );
    assert.notEqual(
      computeFilterHash({ q: /abc/i }),
      computeFilterHash({ q: /abc/ }),
    );
  });
});

describe('cursor codec', () => {
  const spec = createTaskSpec();
  const filterHash = computeFilterHash({ projectId: 'p1', status: 'todo' });

  it('round-trips number, date, and string cursors (including 100 4-byte & Vietnamese chars)', () => {
    const dateVal = new Date('2026-06-15T10:20:30.456Z');

    const numCursor = encodeCursor({
      spec,
      sort: 'number',
      order: 'desc',
      direction: 'after',
      value: 42,
      id: 'task-42',
      filterHash,
    });
    const decodedNum = decodeCursor(numCursor, {
      spec,
      sort: 'number',
      order: 'desc',
      filterHash,
    });
    assert.equal(decodedNum.version, CURSOR_VERSION);
    assert.equal(decodedNum.value, 42);
    assert.equal(typeof decodedNum.value, 'number');
    assert.equal(decodedNum.id, 'task-42');
    assert.equal(decodedNum.direction, 'after');

    const dateCursor = encodeCursor({
      spec,
      sort: 'createdAt',
      order: 'asc',
      direction: 'before',
      value: dateVal,
      id: 'task-99',
      filterHash,
    });
    const decodedDate = decodeCursor(dateCursor, {
      spec,
      sort: 'createdAt',
      order: 'asc',
      filterHash,
    });
    assert.ok(decodedDate.value instanceof Date);
    assert.equal(decodedDate.value.toISOString(), dateVal.toISOString());
    assert.equal(decodedDate.direction, 'before');

    for (const longTitle of [
      'ệ'.repeat(100),
      '😀'.repeat(100),
      '\u0001'.repeat(100),
    ]) {
      const strCursor = encodeCursor({
        spec,
        sort: 'title',
        order: 'asc',
        direction: 'after',
        value: longTitle,
        id: '00000000-0000-4000-8000-000000000001',
        filterHash,
      });
      assert.ok(strCursor.length <= spec.maxCursorLength);
      const decodedStr = decodeCursor(strCursor, {
        spec,
        sort: 'title',
        order: 'asc',
        filterHash,
      });
      assert.equal(decodedStr.value, longTitle);
    }
  });

  it('throws plain internal Error (not PaginationError) when server-side encode fails', () => {
    assert.throws(
      () =>
        encodeCursor({
          spec,
          sort: 'title',
          order: 'asc',
          direction: 'after',
          value: '\u0001'.repeat(200),
          id: '00000000-0000-4000-8000-000000000001',
          filterHash,
        }),
      (err) => err instanceof Error && !(err instanceof PaginationError),
    );
  });

  it('rejects malformed, oversized, non-base64url, and wrong-version cursors', () => {
    assertPaginationError(() => parseCursor(''), 'INVALID_CURSOR');
    assertPaginationError(
      () => parseCursor('a'.repeat(ABSOLUTE_MAX_CURSOR_LENGTH + 1)),
      'INVALID_CURSOR',
    );
    assertPaginationError(
      () =>
        decodeCursor('a'.repeat(spec.maxCursorLength + 1), {
          spec,
          sort: 'number',
          order: 'desc',
          filterHash,
        }),
      'INVALID_CURSOR',
    );
    assertPaginationError(
      () => parseCursor('not+valid/base64='),
      'INVALID_CURSOR',
    );
    const badVersion = Buffer.from(
      JSON.stringify({
        v: 2,
        s: 'number',
        o: 'desc',
        d: 'after',
        k: [{ t: 'number', v: 1 }, 'id-1'],
        h: filterHash,
      }),
      'utf8',
    ).toString('base64url');
    assertPaginationError(() => parseCursor(badVersion), 'INVALID_CURSOR');

    const badTypedValue = Buffer.from(
      JSON.stringify({
        v: 1,
        s: 'number',
        o: 'desc',
        d: 'after',
        k: [{ t: 'string', v: '1' }, 'id-1'],
        h: filterHash,
      }),
      'utf8',
    ).toString('base64url');
    assertPaginationError(
      () =>
        decodeCursor(badTypedValue, {
          spec,
          sort: 'number',
          order: 'desc',
          filterHash,
        }),
      'INVALID_CURSOR',
    );
  });

  it('rejects mismatched sort, order, or filterHash with CURSOR_MISMATCH (D9)', () => {
    const cursor = encodeCursor({
      spec,
      sort: 'number',
      order: 'desc',
      direction: 'after',
      value: 10,
      id: 'id-10',
      filterHash,
    });

    assertPaginationError(
      () =>
        decodeCursor(cursor, {
          spec,
          sort: 'createdAt',
          order: 'desc',
          filterHash,
        }),
      'CURSOR_MISMATCH',
    );
    assertPaginationError(
      () =>
        decodeCursor(cursor, {
          spec,
          sort: 'number',
          order: 'asc',
          filterHash,
        }),
      'CURSOR_MISMATCH',
    );
    assertPaginationError(
      () =>
        decodeCursor(cursor, {
          spec,
          sort: 'number',
          order: 'desc',
          filterHash: computeFilterHash({ projectId: 'p2' }),
        }),
      'CURSOR_MISMATCH',
    );

    const specA = defineListSpec({
      name: 'projects',
      sortable: { createdAt: { field: 'createdAt', type: 'date' } },
      defaultSort: { by: 'createdAt', order: 'desc' },
      limit: { default: 10, max: 50 },
    });
    const specB = defineListSpec({
      name: 'tasks',
      sortable: { createdAt: { field: 'createdAt', type: 'date' } },
      defaultSort: { by: 'createdAt', order: 'desc' },
      limit: { default: 10, max: 50 },
    });
    const unnamedSpec = defineListSpec({
      sortable: { createdAt: { field: 'createdAt', type: 'date' } },
      defaultSort: { by: 'createdAt', order: 'desc' },
      limit: { default: 10, max: 50 },
    });
    const emptyHash = computeFilterHash({});
    const cursorA = encodeCursor({
      spec: specA,
      sort: 'createdAt',
      order: 'desc',
      direction: 'after',
      value: new Date('2026-01-01T00:00:00.000Z'),
      id: 'id-1',
      filterHash: emptyHash,
    });
    assert.equal(
      decodeCursor(cursorA, {
        spec: specA,
        sort: 'createdAt',
        order: 'desc',
        filterHash: emptyHash,
      }).list,
      'projects',
    );
    assertPaginationError(
      () =>
        decodeCursor(cursorA, {
          spec: specB,
          sort: 'createdAt',
          order: 'desc',
          filterHash: emptyHash,
        }),
      'CURSOR_MISMATCH',
    );
    assertPaginationError(
      () =>
        decodeCursor(cursorA, {
          spec: unnamedSpec,
          sort: 'createdAt',
          order: 'desc',
          filterHash: emptyHash,
        }),
      'CURSOR_MISMATCH',
    );
    const cursorUnnamed = encodeCursor({
      spec: unnamedSpec,
      sort: 'createdAt',
      order: 'desc',
      direction: 'after',
      value: new Date('2026-01-01T00:00:00.000Z'),
      id: 'id-1',
      filterHash: emptyHash,
    });
    assertPaginationError(
      () =>
        decodeCursor(cursorUnnamed, {
          spec: specA,
          sort: 'createdAt',
          order: 'desc',
          filterHash: emptyHash,
        }),
      'CURSOR_MISMATCH',
    );
  });
});

describe('buildSeekPredicate and getFieldValue', () => {
  it('builds strict and inclusive predicates for all order and direction combinations', () => {
    assert.deepEqual(
      buildSeekPredicate({
        field: 'number',
        value: 10,
        id: 'id-1',
        order: 'asc',
        direction: 'after',
      }),
      {
        field: 'number',
        idField: '_id',
        value: 10,
        id: 'id-1',
        fieldOp: 'gt',
        tieOp: 'gt',
        inclusive: false,
        queryOrder: 'asc',
        reverseResults: false,
      },
    );

    assert.deepEqual(
      buildSeekPredicate({
        field: 'number',
        value: 10,
        id: 'id-1',
        order: 'desc',
        direction: 'after',
      }),
      {
        field: 'number',
        idField: '_id',
        value: 10,
        id: 'id-1',
        fieldOp: 'lt',
        tieOp: 'lt',
        inclusive: false,
        queryOrder: 'desc',
        reverseResults: false,
      },
    );

    assert.deepEqual(
      buildSeekPredicate({
        field: 'number',
        value: 10,
        id: 'id-1',
        order: 'asc',
        direction: 'before',
      }),
      {
        field: 'number',
        idField: '_id',
        value: 10,
        id: 'id-1',
        fieldOp: 'lt',
        tieOp: 'lt',
        inclusive: false,
        queryOrder: 'desc',
        reverseResults: true,
      },
    );

    assert.deepEqual(
      buildSeekPredicate({
        field: 'number',
        value: 10,
        id: 'id-1',
        order: 'desc',
        direction: 'before',
      }),
      {
        field: 'number',
        idField: '_id',
        value: 10,
        id: 'id-1',
        fieldOp: 'gt',
        tieOp: 'gt',
        inclusive: false,
        queryOrder: 'asc',
        reverseResults: true,
      },
    );

    assert.deepEqual(
      buildSeekPredicate({
        field: 'number',
        value: 10,
        id: 'id-1',
        order: 'asc',
        direction: 'after',
        inclusive: true,
      }),
      {
        field: 'number',
        idField: '_id',
        value: 10,
        id: 'id-1',
        fieldOp: 'gt',
        tieOp: 'gte',
        inclusive: true,
        queryOrder: 'asc',
        reverseResults: false,
      },
    );

    assert.deepEqual(
      buildSeekPredicate({
        field: 'number',
        value: 10,
        id: 'id-1',
        order: 'desc',
        direction: 'after',
        inclusive: true,
      }),
      {
        field: 'number',
        idField: '_id',
        value: 10,
        id: 'id-1',
        fieldOp: 'lt',
        tieOp: 'lte',
        inclusive: true,
        queryOrder: 'desc',
        reverseResults: false,
      },
    );

    assert.deepEqual(
      buildSeekPredicate({
        field: 'number',
        value: 10,
        id: 'id-1',
        order: 'asc',
        direction: 'before',
        inclusive: true,
      }),
      {
        field: 'number',
        idField: '_id',
        value: 10,
        id: 'id-1',
        fieldOp: 'lt',
        tieOp: 'lte',
        inclusive: true,
        queryOrder: 'desc',
        reverseResults: true,
      },
    );
  });

  it('extracts flat and nested field values', () => {
    assert.equal(getFieldValue({ number: 5 }, 'number'), 5);
    assert.equal(getFieldValue({ meta: { rank: 7 } }, 'meta.rank'), 7);
    assert.equal(getFieldValue({ meta: null }, 'meta.rank'), undefined);
  });
});

import { describe, it, beforeAll, afterAll, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const mongoose = require('mongoose');
const {
  defineListSpec,
  PaginationError,
} = require('@lib-infrastructure/pagination');
const { paginate, assertIndexedList } = require('../src');

const uri =
  process.env.DATABASE_TEST_MONGO_URI ??
  'mongodb://127.0.0.1:27017';

async function assertPaginationRejects(promise, expectedReason) {
  await assert.rejects(promise, (err) => {
    assert.ok(err instanceof PaginationError);
    assert.equal(err.code, 'VALIDATION_ERROR');
    assert.equal(err.reason, expectedReason);
    return true;
  });
}

describe('paginate and assertIndexedList (Mongo integration)', () => {
  const dbName = `pagination_test_${randomUUID().replaceAll('-', '')}`;
  let conn;

  beforeAll(async () => {
    conn = await mongoose.createConnection(uri, { dbName }).asPromise();
  });

  afterAll(async () => {
    if (conn) {
      await conn.dropDatabase();
      await conn.close();
    }
  });

  const viCollation = { locale: 'vi', strength: 2 };

  const itemSpec = defineListSpec({
    sortable: {
      rank: { field: 'rank', type: 'number' },
      createdAt: { field: 'createdAt', type: 'date' },
      title: {
        field: 'title',
        type: 'string',
        maxLength: 100,
        collation: viCollation,
      },
    },
    defaultSort: { by: 'rank', order: 'desc' },
    limit: { default: 5, max: 50 },
    filters: ['projectId', 'status'],
    indexedShapes: [['projectId'], ['projectId', 'status']],
  });

  function createItemModel(collectionName, withIndexes = true) {
    const schema = new mongoose.Schema(
      {
        _id: String,
        tenantId: String,
        projectId: String,
        status: String,
        rank: Number,
        title: String,
        createdAt: Date,
        deletedAt: { type: Date, default: null },
      },
      { collection: collectionName, versionKey: false },
    );
    if (withIndexes) {
      const activeOnly = { partialFilterExpression: { deletedAt: null } };
      schema.index({ projectId: 1, rank: 1, _id: 1 }, activeOnly);
      schema.index({ projectId: 1, createdAt: 1, _id: 1 }, activeOnly);
      schema.index(
        { projectId: 1, title: 1, _id: 1 },
        { ...activeOnly, collation: viCollation },
      );
      schema.index({ projectId: 1, status: 1, rank: 1, _id: 1 }, activeOnly);
      schema.index(
        { projectId: 1, status: 1, createdAt: 1, _id: 1 },
        activeOnly,
      );
      schema.index(
        { projectId: 1, status: 1, title: 1, _id: 1 },
        { ...activeOnly, collation: viCollation },
      );
    }
    return conn.model(`Model_${collectionName}`, schema);
  }

  it('traverses full dataset forward (after) and backward (before) with ties, collation, and map', async () => {
    const Model = createItemModel('items_traverse');
    await Model.createIndexes();

    const baseTime = Date.parse('2026-01-01T00:00:00.000Z');
    const titles = [
      'an toàn',
      'Án lệ',
      'bảo mật',
      'Đánh giá',
      'đăng nhập',
      'Alpha',
      'alpha',
    ];
    const docs = [];
    for (let i = 0; i < 23; i++) {
      docs.push({
        _id: `id-${String(i).padStart(3, '0')}`,
        tenantId: 't1',
        projectId: 'p1',
        status: i % 2 === 0 ? 'open' : 'done',
        // Deliberate duplicate ranks and timestamps to exercise tie-breaking by _id
        rank: Math.floor(i / 3),
        title: titles[i % titles.length],
        createdAt: new Date(baseTime + Math.floor(i / 4) * 60_000),
        deletedAt: null,
      });
    }
    // Add soft-deleted record that must never appear
    docs.push({
      _id: 'id-deleted',
      tenantId: 't1',
      projectId: 'p1',
      status: 'open',
      rank: 999,
      title: 'deleted',
      createdAt: new Date(baseTime),
      deletedAt: new Date(),
    });
    await Model.insertMany(docs);

    const baseScope = { deletedAt: null };
    const filter = { projectId: 'p1' };

    for (const sort of ['rank', 'createdAt', 'title']) {
      for (const order of ['asc', 'desc']) {
        const dir = order === 'asc' ? 1 : -1;
        let expectedQ = Model.find({ deletedAt: null, projectId: 'p1' }).sort({
          [sort]: dir,
          _id: dir,
        });
        if (sort === 'title') expectedQ = expectedQ.collation(viCollation);
        const expectedIds = (await expectedQ.lean().exec()).map((d) => d._id);

        // Walk forward via nextCursor
        const forwardIds = [];
        let cursor;
        let lastPage;
        while (true) {
          const page = await paginate(Model, {
            spec: itemSpec,
            request: { sort, order, limit: 4, ...(cursor ? { cursor } : {}) },
            baseScope,
            filter,
            map: (doc) => ({ id: doc._id, rank: doc.rank }),
          });
          if (!cursor) {
            assert.equal(page.pageInfo.hasPrev, false);
            assert.equal(page.pageInfo.prevCursor, null);
          } else {
            assert.equal(page.pageInfo.hasPrev, true);
            assert.ok(page.pageInfo.prevCursor);
          }
          forwardIds.push(...page.items.map((x) => x.id));
          lastPage = page;
          if (!page.pageInfo.hasNext) {
            assert.equal(page.pageInfo.nextCursor, null);
            break;
          }
          assert.ok(page.pageInfo.nextCursor);
          cursor = page.pageInfo.nextCursor;
        }
        assert.deepEqual(forwardIds, expectedIds);

        // Walk backward from the last page via prevCursor
        const pagesBack = [lastPage.items.map((x) => x.id)];
        let prevCursor = lastPage.pageInfo.prevCursor;
        while (prevCursor) {
          const page = await paginate(Model, {
            spec: itemSpec,
            request: { sort, order, limit: 4, cursor: prevCursor },
            baseScope,
            filter,
            map: (doc) => ({ id: doc._id }),
          });
          assert.equal(page.pageInfo.hasNext, true);
          assert.ok(page.pageInfo.nextCursor);
          pagesBack.push(page.items.map((x) => x.id));
          if (!page.pageInfo.hasPrev) {
            assert.equal(page.pageInfo.prevCursor, null);
            break;
          }
          prevCursor = page.pageInfo.prevCursor;
        }
        pagesBack.reverse();
        assert.deepEqual(pagesBack.flat(), expectedIds);
      }
    }
  });

  it('handles anchor on sort change, filter exclusion, past-end fallback, and missing/out-of-scope fallback', async () => {
    const Model = createItemModel('items_anchor');
    await Model.createIndexes();

    const baseTime = Date.parse('2026-02-01T00:00:00.000Z');
    const docs = [];
    for (let i = 1; i <= 12; i++) {
      docs.push({
        _id: `doc-${String(i).padStart(2, '0')}`,
        tenantId: i === 12 ? 't2' : 't1',
        projectId: 'p1',
        status: i <= 6 ? 'open' : 'done',
        rank: i * 10,
        title: `Task ${String(i).padStart(2, '0')}`,
        createdAt: new Date(baseTime + i * 1000),
        deletedAt: i === 11 ? new Date() : null,
      });
    }
    await Model.insertMany(docs);

    const baseScope = { tenantId: 't1', deletedAt: null };

    // 1. Anchor stays at top of page when switching sort to rank asc
    const anchored = await paginate(Model, {
      spec: itemSpec,
      request: { sort: 'rank', order: 'asc', limit: 3, anchor: 'doc-05' },
      baseScope,
      filter: { projectId: 'p1' },
    });
    assert.deepEqual(
      anchored.items.map((d) => d._id),
      ['doc-05', 'doc-06', 'doc-07'],
    );
    assert.equal(anchored.pageInfo.hasPrev, true);
    assert.equal(anchored.pageInfo.hasNext, true);
    assert.ok(anchored.pageInfo.prevCursor);
    assert.ok(anchored.pageInfo.nextCursor);

    // 2. Anchor at very first item has hasPrev=false
    const atStart = await paginate(Model, {
      spec: itemSpec,
      request: { sort: 'rank', order: 'asc', limit: 3, anchor: 'doc-01' },
      baseScope,
      filter: { projectId: 'p1' },
    });
    assert.equal(atStart.pageInfo.hasPrev, false);
    assert.equal(atStart.pageInfo.prevCursor, null);

    // 3. Anchor excluded by new filter (doc-05 is 'open', filtering for 'done' which starts at doc-07)
    const excludedMid = await paginate(Model, {
      spec: itemSpec,
      request: { sort: 'rank', order: 'asc', limit: 3, anchor: 'doc-05' },
      baseScope,
      filter: { projectId: 'p1', status: 'done' },
    });
    assert.deepEqual(
      excludedMid.items.map((d) => d._id),
      ['doc-07', 'doc-08', 'doc-09'],
    );
    assert.equal(excludedMid.pageInfo.hasPrev, false);

    // 4. Anchor excluded by filter AND past end of filtered set (doc-09 is 'done', filtering for 'open' <= doc-06)
    const excludedPastEnd = await paginate(Model, {
      spec: itemSpec,
      request: { sort: 'rank', order: 'asc', limit: 3, anchor: 'doc-09' },
      baseScope,
      filter: { projectId: 'p1', status: 'open' },
    });
    assert.deepEqual(
      excludedPastEnd.items.map((d) => d._id),
      ['doc-04', 'doc-05', 'doc-06'],
    );
    assert.equal(excludedPastEnd.pageInfo.hasNext, false);
    assert.equal(excludedPastEnd.pageInfo.hasPrev, true);

    // 5. Anchor deleted (doc-11) or out of baseScope (doc-12) or nonexistent -> first page fallback
    for (const badAnchor of ['doc-11', 'doc-12', 'doc-missing']) {
      const fallback = await paginate(Model, {
        spec: itemSpec,
        request: { sort: 'rank', order: 'asc', limit: 3, anchor: badAnchor },
        baseScope,
        filter: { projectId: 'p1' },
      });
      assert.deepEqual(
        fallback.items.map((d) => d._id),
        ['doc-01', 'doc-02', 'doc-03'],
      );
      assert.equal(fallback.pageInfo.hasPrev, false);
    }
  });

  it('rejects cursor+anchor, sort/filter mismatches, and ignores baseScope in filterHash', async () => {
    const Model = createItemModel('items_errors');
    await Model.createIndexes();
    await Model.insertMany([
      {
        _id: 'e1',
        tenantId: 't1',
        projectId: 'p1',
        status: 'open',
        rank: 1,
        title: 'a',
        createdAt: new Date('2026-01-01T00:00:00.000Z'),
        deletedAt: null,
      },
      {
        _id: 'e2',
        tenantId: 't1',
        projectId: 'p1',
        status: 'open',
        rank: 2,
        title: 'b',
        createdAt: new Date('2026-01-02T00:00:00.000Z'),
        deletedAt: null,
      },
    ]);

    const p1 = await paginate(Model, {
      spec: itemSpec,
      request: { sort: 'rank', order: 'asc', limit: 1 },
      baseScope: { tenantId: 't1', deletedAt: null },
      filter: { projectId: 'p1', status: 'open' },
    });
    const cursor = p1.pageInfo.nextCursor;
    assert.ok(cursor);

    await assertPaginationRejects(
      paginate(Model, {
        spec: itemSpec,
        request: { sort: 'rank', order: 'asc', limit: 1, cursor, anchor: 'e1' },
        filter: { projectId: 'p1', status: 'open' },
      }),
      'CURSOR_AND_ANCHOR',
    );
    await assertPaginationRejects(
      paginate(Model, {
        spec: itemSpec,
        request: { sort: 'rank', order: 'desc', limit: 1, cursor },
        filter: { projectId: 'p1', status: 'open' },
      }),
      'CURSOR_MISMATCH',
    );
    await assertPaginationRejects(
      paginate(Model, {
        spec: itemSpec,
        request: { sort: 'rank', order: 'asc', limit: 1, cursor },
        filter: { projectId: 'p1', status: 'done' },
      }),
      'CURSOR_MISMATCH',
    );

    // Changing baseScope does not trigger CURSOR_MISMATCH
    const p2 = await paginate(Model, {
      spec: itemSpec,
      request: { sort: 'rank', order: 'asc', limit: 1, cursor },
      baseScope: { deletedAt: null },
      filter: { status: 'open', projectId: 'p1', extraUndef: undefined },
    });
    assert.deepEqual(
      p2.items.map((d) => d._id),
      ['e2'],
    );
  });

  it('supports default Mongoose ObjectId _id models', async () => {
    const schema = new mongoose.Schema(
      { score: Number, createdAt: Date },
      { collection: 'items_oid', versionKey: false },
    );
    schema.index({ score: 1, _id: 1 });
    const OidModel = conn.model('Model_items_oid', schema);
    await OidModel.createIndexes();

    const spec = defineListSpec({
      sortable: { score: { field: 'score', type: 'number' } },
      defaultSort: { by: 'score', order: 'asc' },
      limit: { default: 2, max: 10 },
      filters: [],
      indexedShapes: [[]],
    });

    await OidModel.insertMany([
      { score: 10 },
      { score: 10 },
      { score: 10 },
      { score: 20 },
      { score: 30 },
    ]);

    const seen = [];
    let cursor;
    while (true) {
      const page = await paginate(OidModel, {
        spec,
        request: { limit: 2, ...(cursor ? { cursor } : {}) },
      });
      seen.push(...page.items.map((d) => d._id.toHexString()));
      if (!page.pageInfo.hasNext) break;
      cursor = page.pageInfo.nextCursor;
    }
    assert.equal(seen.length, 5);
    assert.equal(new Set(seen).size, 5);

    await assertIndexedList(OidModel, spec);
  });

  it('assertIndexedList passes for properly indexed model and fails on missing index or collation mismatch', async () => {
    const GoodModel = createItemModel('items_indexed_good', true);
    await GoodModel.createIndexes();

    const baseTime = Date.parse('2026-03-01T00:00:00.000Z');
    const seed = Array.from({ length: 60 }, (_, i) => ({
      _id: `g-${String(i).padStart(3, '0')}`,
      tenantId: 't1',
      projectId: i % 2 === 0 ? 'p1' : 'p2',
      status: i % 3 === 0 ? 'open' : 'done',
      rank: i % 10,
      title: `Item ${i}`,
      createdAt: new Date(baseTime + i * 1000),
      deletedAt: null,
    }));
    await GoodModel.insertMany(seed);

    await assertIndexedList(GoodModel, itemSpec, {
      baseScope: { deletedAt: null },
      sampleFilters: { projectId: 'p1', status: 'done' },
      limit: 5,
    });

    // Missing indexes -> must fail
    const BadModel = createItemModel('items_indexed_bad', false);
    await BadModel.insertMany(seed);
    await assert.rejects(
      assertIndexedList(BadModel, itemSpec, {
        baseScope: { deletedAt: null },
        sampleFilters: { projectId: 'p1', status: 'done' },
        limit: 5,
      }),
      /assertIndexedList failed/,
    );

    // Wrong collation on string index -> must fail
    const wrongCollationSchema = new mongoose.Schema(
      { _id: String, projectId: String, title: String },
      { collection: 'items_wrong_collation', versionKey: false },
    );
    wrongCollationSchema.index({ projectId: 1, title: 1, _id: 1 }); // no vi collation!
    const WrongCollationModel = conn.model(
      'Model_items_wrong_collation',
      wrongCollationSchema,
    );
    await WrongCollationModel.createIndexes();
    await WrongCollationModel.insertMany(
      seed.map((d) => ({ _id: d._id, projectId: d.projectId, title: d.title })),
    );

    const titleSpec = defineListSpec({
      sortable: {
        title: {
          field: 'title',
          type: 'string',
          maxLength: 100,
          collation: viCollation,
        },
      },
      defaultSort: { by: 'title', order: 'asc' },
      limit: { default: 5, max: 20 },
      filters: ['projectId'],
      indexedShapes: [['projectId']],
    });
    await assert.rejects(
      assertIndexedList(WrongCollationModel, titleSpec, {
        sampleFilters: { projectId: 'p1' },
        limit: 5,
      }),
      /in-memory SORT|missing IXSCAN|COLLSCAN/,
    );

    // SF1: missing filter-prefix index ({ projectId, rank, _id } exists, but { projectId, status, rank, _id } is missing)
    const missingPrefixSchema = new mongoose.Schema(
      { _id: String, projectId: String, status: String, rank: Number },
      { collection: 'items_missing_prefix', versionKey: false },
    );
    missingPrefixSchema.index({ projectId: 1, rank: 1, _id: 1 });
    const MissingPrefixModel = conn.model(
      'Model_items_missing_prefix',
      missingPrefixSchema,
    );
    await MissingPrefixModel.createIndexes();
    await MissingPrefixModel.insertMany(
      Array.from({ length: 20 }, (_, i) => ({
        _id: `mp-${String(i).padStart(3, '0')}`,
        projectId: 'p1',
        status: 'open',
        rank: i,
      })),
    );
    const prefixSpec = defineListSpec({
      sortable: { rank: { field: 'rank', type: 'number' } },
      defaultSort: { by: 'rank', order: 'asc' },
      limit: { default: 5, max: 20 },
      filters: ['projectId', 'status'],
      indexedShapes: [['projectId', 'status']],
    });
    await assert.rejects(
      assertIndexedList(MissingPrefixModel, prefixSpec, {
        sampleFilters: { projectId: 'p1', status: 'open' },
        limit: 5,
      }),
      /does not cover filter field "status"/,
    );

    // SF1: under-seeded / empty collection fails by default
    const emptySchema = new mongoose.Schema(
      { _id: String, rank: Number },
      { collection: 'items_empty_check', versionKey: false },
    );
    emptySchema.index({ rank: 1, _id: 1 });
    const EmptyModel = conn.model('Model_items_empty_check', emptySchema);
    await EmptyModel.createIndexes();
    const emptySpec = defineListSpec({
      sortable: { rank: { field: 'rank', type: 'number' } },
      defaultSort: { by: 'rank', order: 'asc' },
      limit: { default: 5, max: 20 },
      filters: [],
      indexedShapes: [[]],
    });
    await assert.rejects(
      assertIndexedList(EmptyModel, emptySpec, { limit: 5 }),
      /under-seeded fixture/,
    );
  });

  it('paginates 100 4-byte UTF-8 and 100 Vietnamese accented chars sorted by string column (B2)', async () => {
    const Model = createItemModel('items_utf8_long', true);
    await Model.createIndexes();
    const baseTime = Date.parse('2026-04-01T00:00:00.000Z');
    const longEmoji = '😀'.repeat(100);
    const longVi = 'ệ'.repeat(100);
    const docs = [
      {
        _id: '00000000-0000-4000-8000-000000000001',
        tenantId: 't1',
        projectId: 'p1',
        status: 'open',
        rank: 1,
        title: longVi,
        createdAt: new Date(baseTime),
        deletedAt: null,
      },
      {
        _id: '00000000-0000-4000-8000-000000000002',
        tenantId: 't1',
        projectId: 'p1',
        status: 'open',
        rank: 2,
        title: longEmoji,
        createdAt: new Date(baseTime + 1000),
        deletedAt: null,
      },
      {
        _id: '00000000-0000-4000-8000-000000000003',
        tenantId: 't1',
        projectId: 'p1',
        status: 'open',
        rank: 3,
        title: 'An',
        createdAt: new Date(baseTime + 2000),
        deletedAt: null,
      },
    ];
    await Model.insertMany(docs);

    const seen = [];
    let cursor;
    while (true) {
      const page = await paginate(Model, {
        spec: itemSpec,
        request: { sort: 'title', order: 'asc', limit: 1, ...(cursor ? { cursor } : {}) },
        baseScope: { deletedAt: null },
        filter: { projectId: 'p1' },
      });
      seen.push(...page.items.map((d) => d.title));
      if (!page.pageInfo.hasNext) break;
      cursor = page.pageInfo.nextCursor;
    }
    assert.equal(seen.length, 3);
    assert.ok(seen.includes(longEmoji));
    assert.ok(seen.includes(longVi));
    assert.ok(seen.includes('An'));
  });

  it('binds cursor to spec.name and routeScope while still excluding baseScope (R1)', async () => {
    const Model = createItemModel('items_r1_scope', true);
    await Model.createIndexes();
    await Model.insertMany([
      {
        _id: 'r1-1',
        tenantId: 't1',
        projectId: 'p1',
        status: 'open',
        rank: 1,
        title: 'a',
        createdAt: new Date('2026-01-01T00:00:00.000Z'),
        deletedAt: null,
      },
      {
        _id: 'r1-2',
        tenantId: 't1',
        projectId: 'p1',
        status: 'open',
        rank: 2,
        title: 'b',
        createdAt: new Date('2026-01-02T00:00:00.000Z'),
        deletedAt: null,
      },
    ]);

    const specA = defineListSpec({
      name: 'list-a',
      sortable: { rank: { field: 'rank', type: 'number' } },
      defaultSort: { by: 'rank', order: 'asc' },
      limit: { default: 1, max: 10 },
      filters: ['status'],
      indexedShapes: [[]],
    });
    const specB = defineListSpec({
      name: 'list-b',
      sortable: { rank: { field: 'rank', type: 'number' } },
      defaultSort: { by: 'rank', order: 'asc' },
      limit: { default: 1, max: 10 },
      filters: ['status'],
      indexedShapes: [[]],
    });

    const page1 = await paginate(Model, {
      spec: specA,
      request: { limit: 1 },
      baseScope: { tenantId: 't1', projectId: 'p1', deletedAt: null },
      routeScope: { route: 'project', projectId: 'p1' },
      filter: {},
    });
    const cursor = page1.pageInfo.nextCursor;
    assert.ok(cursor);

    // Different routeScope -> CURSOR_MISMATCH
    await assertPaginationRejects(
      paginate(Model, {
        spec: specA,
        request: { limit: 1, cursor },
        baseScope: { tenantId: 't1', projectId: 'p2', deletedAt: null },
        routeScope: { route: 'project', projectId: 'p2' },
        filter: {},
      }),
      'CURSOR_MISMATCH',
    );
    await assertPaginationRejects(
      paginate(Model, {
        spec: specA,
        request: { limit: 1, cursor },
        baseScope: { tenantId: 't1', deletedAt: null },
        routeScope: { route: 'me' },
        filter: {},
      }),
      'CURSOR_MISMATCH',
    );
    // Different spec.name -> CURSOR_MISMATCH
    await assertPaginationRejects(
      paginate(Model, {
        spec: specB,
        request: { limit: 1, cursor },
        baseScope: { tenantId: 't1', projectId: 'p1', deletedAt: null },
        routeScope: { route: 'project', projectId: 'p1' },
        filter: {},
      }),
      'CURSOR_MISMATCH',
    );
    // Same spec.name + routeScope + changed baseScope -> succeeds
    const page2 = await paginate(Model, {
      spec: specA,
      request: { limit: 1, cursor },
      baseScope: { deletedAt: null },
      routeScope: { route: 'project', projectId: 'p1' },
      filter: {},
    });
    assert.deepEqual(
      page2.items.map((d) => d._id),
      ['r1-2'],
    );
  });

  it('assertIndexedList fails when an $or filter exceeds MAX_FLAT_OR_BRANCHES / produces nested $or (R2)', async () => {
    const Model = createItemModel('items_r2_nested_or', true);
    await Model.createIndexes();
    const docs = Array.from({ length: 40 }, (_, i) => ({
      _id: `n-${String(i).padStart(3, '0')}`,
      tenantId: 't1',
      projectId: `p-${i}`,
      status: 'open',
      rank: i,
      title: `t-${i}`,
      createdAt: new Date(Date.UTC(2026, 0, 1) + i * 1000),
      deletedAt: null,
    }));
    await Model.insertMany(docs);

    const thirtyThreeProjects = Array.from({ length: 33 }, (_, i) => ({
      projectId: `p-${i}`,
    }));
    const spec = defineListSpec({
      sortable: { rank: { field: 'rank', type: 'number' } },
      defaultSort: { by: 'rank', order: 'asc' },
      limit: { default: 5, max: 20 },
      filters: ['projectId'],
      indexedShapes: [['projectId']],
    });
    await assert.rejects(
      assertIndexedList(Model, spec, {
        baseScope: { deletedAt: null },
        sampleFilters: {
          projectId: () => ({ $or: thirtyThreeProjects }),
        },
        limit: 4,
        orKeyAllowance: 100,
      }),
      /nested \$or detected/,
    );
  });
});

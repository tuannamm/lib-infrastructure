const { describe, test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { seed, id, spec, scope, docs, ordered } = require('./fixtures.cjs');

const ids = (rows) => rows.map((row) => row._id);
const decode = (token) => JSON.parse(Buffer.from(token, 'base64url').toString('utf8'));
const editCursor = (token, patch) => Buffer.from(JSON.stringify({ ...decode(token), ...patch })).toString('base64url');
const sorts = ['number', 'createdAt', 'title'];
const orders = ['asc', 'desc'];

/** @param {string} name @param {() => Promise<import('./contract').Adapter>} createAdapter */
function registerConformance(name, createAdapter) {
  describe(name, { concurrency: false }, () => {
    let adapter;
    before(async () => { adapter = await createAdapter(); console.log(`PAGINATION_SEED=${seed} adapter=${name}`); });
    after(async () => { await adapter?.close(); });
    const run = (name, fn) => test(name, { timeout: 30000 }, fn);
    const call = (request = {}, filter = {}, baseScope = scope, definition = spec()) =>
      adapter.paginate({ spec: adapter.defineSpec(definition), request, baseScope, filter });
    function contract(page, limit) {
      assert.deepEqual(Object.keys(page).sort(), ['items', 'pageInfo']);
      assert.ok(Array.isArray(page.items));
      assert.deepEqual(Object.keys(page.pageInfo).sort(), ['hasNext', 'hasPrev', 'limit', 'nextCursor', 'prevCursor']);
      assert.equal(page.pageInfo.limit, limit);
      assert.equal(typeof page.pageInfo.hasNext, 'boolean');
      assert.equal(typeof page.pageInfo.hasPrev, 'boolean');
      assert.ok(page.items.length <= limit);
      for (const key of ['nextCursor', 'prevCursor']) {
        const token = page.pageInfo[key];
        assert.ok(token === null || (typeof token === 'string' && token.length <= 512 && /^[A-Za-z0-9_-]+$/.test(token)));
      }
      assert.equal(page.pageInfo.nextCursor !== null, page.pageInfo.hasNext);
      assert.equal(page.pageInfo.prevCursor !== null, page.pageInfo.hasPrev);
    }
    async function rejection(action, reason) {
      await assert.rejects(async () => action(), (error) => {
        assert.ok(error instanceof adapter.PaginationError, 'exported PaginationError instance');
        assert.equal(error.code, 'VALIDATION_ERROR');
        assert.equal(error.reason, reason);
        return true;
      });
    }
    async function traverse(request, expected, filter = {}, baseScope = scope) {
      let page = await call(request, filter, baseScope);
      const seen = [];
      let calls = 0;
      for (;;) {
        contract(page, request.limit);
        assert.equal(page.pageInfo.hasPrev, calls > 0);
        seen.push(...page.items);
        assert.equal(new Set(ids(seen)).size, seen.length, 'no duplicate IDs on after');
        assert.ok(++calls <= expected.length + 2, 'after cursor must make progress');
        if (!page.pageInfo.hasNext) break;
        page = await call({ ...request, cursor: page.pageInfo.nextCursor }, filter, baseScope);
      }
      assert.deepEqual(ids(seen), ids(expected), 'after: exact order, no gaps');
      let backwards = [...page.items];
      let backwardsCalls = 0;
      while (page.pageInfo.hasPrev) {
        page = await call({ ...request, cursor: page.pageInfo.prevCursor }, filter, baseScope);
        contract(page, request.limit);
        assert.equal(page.pageInfo.hasNext, true, 'before always reports hasNext');
        backwards = [...page.items, ...backwards];
        assert.equal(new Set(ids(backwards)).size, backwards.length, 'no duplicate IDs on before');
        assert.ok(++backwardsCalls <= expected.length + 2, 'before cursor must make progress');
      }
      assert.deepEqual(ids(backwards), ids(expected), 'before: exact order, no gaps');
    }

    for (const sort of sorts) for (const order of orders) {
      run(`traversal ${sort} ${order}: seeded after then before`, async () => {
        for (let trial = 0; trial < 4; trial++) {
          const rows = docs(53 + trial * 11, seed + trial);
          await adapter.seed(rows);
          await traverse({ sort, order, limit: [1, 7, 13, 25][trial] }, ordered(rows, sort, order));
        }
      });
      run(`equal values ${sort} ${order}: _id breaks every tie`, async () => {
        const rows = docs(79).map((row) => ({ ...row, number: 1, createdAt: new Date('2026-01-01'), title: 'An' }));
        await adapter.seed(rows);
        await traverse({ sort, order, limit: 6 }, ordered(rows, sort, order));
      });
      for (const direction of ['after', 'before']) {
        run(`mutation ${sort} ${order} ${direction}: persistent rows have no gaps or duplicates`, async () => {
          const rows = ordered(docs(83), sort, order);
          const doomed = rows.filter((_, n) => n % 4 === 1);
          const persistent = rows.filter((row) => !doomed.includes(row));
          await adapter.seed(rows);
          const request = { sort, order, limit: 7 };
          // Start a backward traversal at the last row without fabricating a cursor.
          let page = await call(direction === 'before' ? { ...request, anchor: rows.at(-1)._id, limit: 1 } : request);
          let seen = [...page.items];
          let step = 0;
          while (page.pageInfo[direction === 'after' ? 'hasNext' : 'hasPrev']) {
            const token = page.pageInfo[direction === 'after' ? 'nextCursor' : 'prevCursor'];
            if (step === 0) await adapter.remove(ids(doomed));
            if (step < 4) {
              const additions = docs(2, seed + step).map((row, n) => ({
                ...row, _id: id(10000 + step * 2 + n), number: n ? 999 : -999,
                createdAt: new Date(n ? '2030-01-01' : '2020-01-01'), title: n ? 'Zulu' : 'AAA',
              }));
              await adapter.insert(additions);
            }
            page = await call({ ...request, cursor: token });
            contract(page, request.limit);
            seen = direction === 'after' ? [...seen, ...page.items] : [...page.items, ...seen];
            assert.equal(new Set(ids(seen)).size, seen.length, 'mutations must not repeat any row');
            assert.ok(++step < 40, 'mutation traversal must terminate');
          }
          const stableIds = new Set(ids(persistent));
          assert.deepEqual(ids(seen).filter((key) => stableIds.has(key)), ids(persistent));
        });
      }
      run(`deleted cursor row ${sort} ${order}: seek uses encoded values`, async () => {
        const rows = ordered(docs(23), sort, order);
        await adapter.seed(rows);
        const request = { sort, order, limit: 7 };
        const first = await call(request);
        await adapter.remove([first.items.at(-1)._id]);
        const next = await call({ ...request, cursor: first.pageInfo.nextCursor });
        assert.deepEqual(ids(next.items), ids(rows.slice(7, 14)));
        await adapter.remove([next.items[0]._id]);
        const previous = await call({ ...request, cursor: next.pageInfo.prevCursor });
        assert.deepEqual(ids(previous.items), ids(rows.slice(0, 6)));
      });
      run(`anchor inclusive ${sort} ${order}: changed sort keeps anchor first`, async () => {
        const rows = docs(43);
        await adapter.seed(rows);
        const old = await call({ sort: sort === 'number' ? 'title' : 'number', order: order === 'asc' ? 'desc' : 'asc', limit: 7 });
        const anchor = old.items[0]._id;
        const expected = ordered(rows, sort, order);
        const start = expected.findIndex((row) => row._id === anchor);
        const page = await call({ sort, order, limit: 7, anchor });
        assert.deepEqual(ids(page.items), ids(expected.slice(start, start + 7)));
        assert.equal(page.items[0]._id, anchor);
        assert.equal(page.pageInfo.hasPrev, start > 0);
        assert.equal(page.pageInfo.hasNext, expected.length - start > 7);
      });
      run(`anchor filtered ${sort} ${order}: nearest inclusive tuple under new filter`, async () => {
        const rows = ordered(docs(43), sort, order).map((row, n) => ({ ...row, status: n === 17 ? 'closed' : 'open' }));
        await adapter.seed(rows);
        const old = await call({ sort, order, limit: 1, anchor: rows[17]._id });
        const page = await call({ sort, order, limit: 7, anchor: old.items[0]._id }, { status: 'open' });
        assert.deepEqual(ids(page.items), ids(rows.slice(18, 25)));
        assert.equal(page.pageInfo.hasPrev, true);
        assert.equal(page.pageInfo.hasNext, true);
      });
      for (const state of ['deleted', 'foreign tenant', 'soft deleted', 'missing']) {
        run(`anchor ${state} ${sort} ${order}: fallback first page respects baseScope`, async () => {
          const rows = docs(43);
          const anchor = { ...docs(1)[0], _id: id(1000), number: 1000, title: 'Zulu', createdAt: new Date('2030-01-01') };
          if (state === 'foreign tenant') anchor.tenant = 'denied';
          if (state === 'soft deleted') anchor.deletedAt = new Date();
          await adapter.seed([...rows, ...(state === 'missing' ? [] : [anchor])]);
          if (state === 'deleted') await adapter.remove([anchor._id]);
          const page = await call({ sort, order, limit: 7, anchor: anchor._id });
          assert.deepEqual(ids(page.items), ids(ordered(rows, sort, order).slice(0, 7)));
          assert.equal(page.pageInfo.hasPrev, false);
          assert.equal(page.pageInfo.hasNext, true);
        });
      }
      run(`scope ${sort} ${order}: cursor cannot expose foreign or soft-deleted rows`, async () => {
        const rows = docs(31);
        const foreign = docs(29, seed + 7).map((row, n) => ({ ...row, _id: id(2000 + n), tenant: 'denied' }));
        const deleted = docs(29, seed + 9).map((row, n) => ({ ...row, _id: id(3000 + n), deletedAt: new Date() }));
        await adapter.seed([...rows, ...foreign, ...deleted]);
        await traverse({ sort, order, limit: 5 }, ordered(rows, sort, order));
      });
    }

    for (const count of [0, 7, 8]) {
      run(`limit+1 boundary ${count}: first/after/before flags`, async () => {
        const rows = ordered(docs(count), 'number', 'asc');
        await adapter.seed(rows);
        const request = { sort: 'number', order: 'asc', limit: 7 };
        const first = await call(request);
        contract(first, 7);
        assert.deepEqual(ids(first.items), ids(rows.slice(0, 7)));
        assert.equal(first.pageInfo.hasNext, count > 7);
        assert.equal(first.pageInfo.hasPrev, false);
        if (count > 7) {
          const second = await call({ ...request, cursor: first.pageInfo.nextCursor });
          assert.deepEqual(ids(second.items), ids(rows.slice(7)));
          assert.equal(second.pageInfo.hasNext, false);
          assert.equal(second.pageInfo.hasPrev, true);
          const previous = await call({ ...request, cursor: second.pageInfo.prevCursor });
          assert.deepEqual(ids(previous.items), ids(rows.slice(0, 7)));
          assert.equal(previous.pageInfo.hasNext, true);
          assert.equal(previous.pageInfo.hasPrev, false);
        }
      });
    }
    for (const direction of ['after', 'before']) {
      run(`empty ${direction}: falls back to nearest surviving rows or empty when none match`, async () => {
        const rows = ordered(docs(16), 'number', 'desc');
        await adapter.seed(rows);
        const first = await call({ limit: 4 });
        const second = await call({ limit: 4, cursor: first.pageInfo.nextCursor });
        const third = await call({ limit: 4, cursor: second.pageInfo.nextCursor });
        assert.deepEqual(ids(first.items), ids(rows.slice(0, 4)));
        assert.deepEqual(ids(second.items), ids(rows.slice(4, 8)));
        assert.deepEqual(ids(third.items), ids(rows.slice(8, 12)));

        if (direction === 'after') {
          // Delete everything strictly after second's last item (rows[7]); key row rows[7] still exists.
          await adapter.remove(ids(rows.slice(8)));
          const fallback = await call({ limit: 4, cursor: second.pageInfo.nextCursor });
          contract(fallback, 4);
          assert.deepEqual(ids(fallback.items), ids(rows.slice(4, 8)));
          assert.equal(fallback.pageInfo.hasNext, false);
          assert.equal(fallback.pageInfo.nextCursor, null);
          assert.equal(fallback.pageInfo.hasPrev, true);
          assert.ok(fallback.pageInfo.prevCursor);
          const prev = await call({ limit: 4, cursor: fallback.pageInfo.prevCursor });
          contract(prev, 4);
          assert.deepEqual(ids(prev.items), ids(rows.slice(0, 4)));
          assert.equal(prev.pageInfo.hasPrev, false);
          assert.equal(prev.pageInfo.prevCursor, null);
        } else {
          // Delete everything strictly before second's first item (rows[4]); key row rows[4] still exists.
          await adapter.remove(ids(rows.slice(0, 4)));
          const fallback = await call({ limit: 4, cursor: second.pageInfo.prevCursor });
          contract(fallback, 4);
          assert.deepEqual(ids(fallback.items), ids(rows.slice(4, 8)));
          assert.equal(fallback.pageInfo.hasPrev, false);
          assert.equal(fallback.pageInfo.prevCursor, null);
          assert.equal(fallback.pageInfo.hasNext, true);
          assert.ok(fallback.pageInfo.nextCursor);
          const next = await call({ limit: 4, cursor: fallback.pageInfo.nextCursor });
          contract(next, 4);
          assert.deepEqual(ids(next.items), ids(rows.slice(8, 12)));
          assert.equal(next.pageInfo.hasNext, true);
          assert.ok(next.pageInfo.nextCursor);
        }

        // Delete all rows -> empty page with both flags false and both cursors null.
        const cursor = direction === 'after' ? second.pageInfo.nextCursor : second.pageInfo.prevCursor;
        await adapter.seed([]);
        const empty = await call({ limit: 4, cursor });
        contract(empty, 4);
        assert.deepEqual(empty.items, []);
        assert.equal(empty.pageInfo.hasNext, false);
        assert.equal(empty.pageInfo.hasPrev, false);
        assert.equal(empty.pageInfo.nextCursor, null);
        assert.equal(empty.pageInfo.prevCursor, null);
      });
    }
    for (const start of [0, 3, 7, 8, 14]) {
      run(`anchor flags at position ${start}: reverse probe and limit+1`, async () => {
        const rows = ordered(docs(15), 'number', 'asc');
        await adapter.seed(rows);
        const page = await call({ sort: 'number', order: 'asc', limit: 7, anchor: rows[start]._id });
        contract(page, 7);
        assert.deepEqual(ids(page.items), ids(rows.slice(start, start + 7)));
        assert.equal(page.pageInfo.hasPrev, start > 0);
        assert.equal(page.pageInfo.hasNext, 15 - start > 7);
      });
    }
    run('anchor reverse probe applies new user filter', async () => {
      const rows = ordered(docs(15), 'number', 'asc').map((row, n) => ({ ...row, status: n < 7 ? 'closed' : 'open' }));
      await adapter.seed(rows);
      const page = await call({ sort: 'number', order: 'asc', limit: 7, anchor: rows[7]._id }, { status: 'open' });
      assert.equal(page.pageInfo.hasPrev, false);
      assert.equal(page.pageInfo.hasNext, true);
    });
    run('anchor reverse probe applies baseScope', async () => {
      const rows = ordered(docs(15), 'number', 'asc');
      const outsider = { ...rows[0], _id: id(9000), number: -999, tenant: 'denied' };
      const deleted = { ...rows[0], _id: id(9001), number: -999, deletedAt: new Date() };
      await adapter.seed([...rows, outsider, deleted]);
      const page = await call({ sort: 'number', order: 'asc', limit: 7, anchor: rows[0]._id });
      assert.deepEqual(ids(page.items), ids(rows.slice(0, 7)));
      assert.equal(page.pageInfo.hasPrev, false);
    });
    run('filtered anchor beyond all matching rows lands on nearest tail rows with valid cursors', async () => {
      const rows = ordered(docs(15), 'number', 'asc').map((row, n) => ({ ...row, status: n < 10 ? 'open' : 'closed' }));
      await adapter.seed(rows);
      const tail = await call({ sort: 'number', order: 'asc', limit: 4, anchor: rows[14]._id }, { status: 'open' });
      assert.deepEqual(ids(tail.items), ids(rows.slice(6, 10)));
      assert.equal(tail.pageInfo.hasNext, false);
      assert.equal(tail.pageInfo.nextCursor, null);
      assert.equal(tail.pageInfo.hasPrev, true);
      assert.ok(tail.pageInfo.prevCursor);
      const mid = await call({ sort: 'number', order: 'asc', limit: 4, cursor: tail.pageInfo.prevCursor }, { status: 'open' });
      assert.deepEqual(ids(mid.items), ids(rows.slice(2, 6)));
      assert.equal(mid.pageInfo.hasPrev, true);
      assert.ok(mid.pageInfo.prevCursor);
      const head = await call({ sort: 'number', order: 'asc', limit: 4, cursor: mid.pageInfo.prevCursor }, { status: 'open' });
      assert.deepEqual(ids(head.items), ids(rows.slice(0, 2)));
      assert.equal(head.pageInfo.hasPrev, false);
      assert.equal(head.pageInfo.prevCursor, null);

      const smallTail = await call({ sort: 'number', order: 'asc', limit: 12, anchor: rows[14]._id }, { status: 'open' });
      assert.deepEqual(ids(smallTail.items), ids(rows.slice(0, 10)));
      assert.equal(smallTail.pageInfo.hasNext, false);
      assert.equal(smallTail.pageInfo.nextCursor, null);
      assert.equal(smallTail.pageInfo.hasPrev, false);
      assert.equal(smallTail.pageInfo.prevCursor, null);

      const empty = await call({ sort: 'number', order: 'asc', limit: 4, anchor: rows[14]._id }, { status: 'none' });
      assert.deepEqual(empty.items, []);
      assert.equal(empty.pageInfo.hasNext, false);
      assert.equal(empty.pageInfo.nextCursor, null);
      assert.equal(empty.pageInfo.hasPrev, false);
      assert.equal(empty.pageInfo.prevCursor, null);
    });
    run('defaults and maximum limit match spec', async () => {
      const rows = docs(31);
      await adapter.seed(rows);
      const page = await call();
      contract(page, 7);
      assert.deepEqual(ids(page.items), ids(ordered(rows, 'number', 'desc').slice(0, 7)));
      contract(await call({ limit: 25 }), 25);
    });
    run('cursor endpoints encode v/s/o/d/k/h and typed tuple values', async () => {
      const rows = docs(17);
      await adapter.seed(rows);
      for (const sort of sorts) {
        const first = await call({ sort, order: 'asc', limit: 7 });
        const second = await call({ sort, order: 'asc', limit: 7, cursor: first.pageInfo.nextCursor });
        for (const [token, direction, row] of [
          [first.pageInfo.nextCursor, 'after', first.items.at(-1)],
          [second.pageInfo.prevCursor, 'before', second.items[0]],
        ]) {
          const cursor = decode(token);
          assert.equal(cursor.v, 1); assert.equal(cursor.s, sort);
          assert.equal(cursor.o, 'asc'); assert.equal(cursor.d, direction);
          assert.ok(Array.isArray(cursor.k)); assert.equal(cursor.k.length, 2);
          assert.equal(cursor.k[1], String(row._id));
          assert.equal(typeof cursor.h, 'string'); assert.ok(cursor.h.length > 0);
          // The plan intentionally leaves the typedValue object's key names open.
          assert.ok(cursor.k[0] && typeof cursor.k[0] === 'object');
        }
      }
    });
    for (const [label, cursor] of [
      ['bad base64', '!not_base64!'], ['bad JSON', Buffer.from('{').toString('base64url')],
      ['over 512 chars', 'A'.repeat(513)], ['empty token', ''],
    ]) run(`reject ${label}: INVALID_CURSOR`, async () => {
      await adapter.seed(docs());
      await rejection(() => call({ cursor }), 'INVALID_CURSOR');
    });
    run('reject non-base64url character appended to valid cursor: INVALID_CURSOR', async () => {
      await adapter.seed(docs());
      const page = await call();
      await rejection(() => call({ cursor: `${page.pageInfo.nextCursor}!` }), 'INVALID_CURSOR');
    });
    run('reject overlong otherwise valid cursor JSON: INVALID_CURSOR', async () => {
      await adapter.seed(docs());
      const page = await call();
      const json = Buffer.from(page.pageInfo.nextCursor, 'base64url').toString('utf8');
      const cursor = Buffer.from(json + ' '.repeat(400)).toString('base64url');
      assert.ok(cursor.length > 512);
      assert.deepEqual(decode(cursor), decode(page.pageInfo.nextCursor));
      await rejection(() => call({ cursor }), 'INVALID_CURSOR');
    });
    run('reject wrong version: INVALID_CURSOR', async () => {
      await adapter.seed(docs());
      const page = await call();
      await rejection(() => call({ cursor: editCursor(page.pageInfo.nextCursor, { v: 2 }) }), 'INVALID_CURSOR');
    });
    for (const [label, change] of [['sort', { sort: 'title' }], ['order', { order: 'asc' }]]) {
      run(`reject ${label} mismatch: CURSOR_MISMATCH`, async () => {
        await adapter.seed(docs());
        const page = await call();
        await rejection(() => call({ ...change, cursor: page.pageInfo.nextCursor }), 'CURSOR_MISMATCH');
      });
    }
    run('reject user filter mismatch: CURSOR_MISMATCH', async () => {
      await adapter.seed(docs());
      const page = await call({}, { status: 'open' });
      await rejection(() => call({ cursor: page.pageInfo.nextCursor }, { status: 'closed' }), 'CURSOR_MISMATCH');
    });
    run('filter hash ignores object key order; changed limit is allowed', async () => {
      await adapter.seed(docs());
      const filter = { status: 'open', tenant: 'allowed' };
      const definition = spec(); definition.filters.push('tenant');
      const first = await call({ limit: 3 }, filter, scope, definition);
      const next = await call({ limit: 5, cursor: first.pageInfo.nextCursor }, { tenant: 'allowed', status: 'open' }, scope, definition);
      const expected = ordered(docs().filter((row) => row.status === 'open'), 'number', 'desc');
      assert.deepEqual(ids(next.items), ids(expected.slice(3, 8)));
    });
    run('filter hash excludes baseScope but changed scope is reapplied', async () => {
      const allowed = docs(19);
      const denied = docs(19).map((row, n) => ({ ...row, _id: id(5000 + n), tenant: 'denied' }));
      await adapter.seed([...allowed, ...denied]);
      const first = await call({ sort: 'number', order: 'asc', limit: 7 });
      const changedScope = { tenant: 'denied', deletedAt: null };
      const page = await call({ sort: 'number', order: 'asc', limit: 25, cursor: first.pageInfo.nextCursor }, {}, changedScope);
      const marker = first.items.at(-1);
      const combined = ordered([marker, ...denied], 'number', 'asc');
      assert.deepEqual(ids(page.items), ids(combined.slice(combined.findIndex((row) => row._id === marker._id) + 1)));
      assert.ok(page.items.every((row) => row.tenant === 'denied'));
    });
    run('reject cursor plus anchor: CURSOR_AND_ANCHOR', async () => {
      await adapter.seed(docs());
      const first = await call();
      await rejection(() => call({ cursor: first.pageInfo.nextCursor, anchor: first.items[0]._id }), 'CURSOR_AND_ANCHOR');
    });
    run('reject unknown sort: INVALID_SORT', async () => {
      await adapter.seed(docs());
      await rejection(() => call({ sort: 'unlisted' }), 'INVALID_SORT');
    });
    for (const limit of [0, -1, 26, 1.5, NaN, Infinity]) {
      run(`reject limit ${limit}: INVALID_LIMIT`, async () => {
        await adapter.seed(docs());
        await rejection(() => call({ limit }), 'INVALID_LIMIT');
      });
    }
    for (const sort of sorts) run(`reject nullable ${sort}: INVALID_SPEC`, async () => {
      const definition = spec(); definition.sortable[sort].nullable = true;
      await rejection(() => adapter.defineSpec(definition), 'INVALID_SPEC');
    });
    for (const defect of ['default sort outside whitelist', 'default exceeds max']) {
      run(`reject ${defect}: INVALID_SPEC`, async () => {
        const definition = spec();
        if (defect === 'default exceeds max') definition.limit.default = 26;
        else definition.defaultSort.by = 'missing';
        await rejection(() => adapter.defineSpec(definition), 'INVALID_SPEC');
      });
    }
  });
}
module.exports = { registerConformance };

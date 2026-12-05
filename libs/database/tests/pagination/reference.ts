const { createHash } = require('node:crypto');

class PaginationError extends Error {
  code = 'VALIDATION_ERROR';
  constructor(reason) { super(reason); this.reason = reason; }
}
const fail = (reason) => { throw new PaginationError(reason); };
function defineSpec(spec) {
  if (!spec.sortable[spec.defaultSort.by] || spec.limit.default < 1 ||
      spec.limit.default > spec.limit.max ||
      Object.values(spec.sortable).some((field) => field.nullable)) fail('INVALID_SPEC');
  return spec;
}
function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === 'object') {
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonical(value[key])]));
  }
  return value;
}
const hash = (value) => createHash('sha256').update(JSON.stringify(canonical(value))).digest('hex');
const matches = (row, filter) => Object.entries(filter).every(([key, value]) => row[key] === value);

// Keep cloned arrays/objects in the Jest realm; native structuredClone uses host prototypes.
function clone(value) {
  if (value instanceof Date) return new Date(value.getTime());
  if (Array.isArray(value)) return value.map(clone);
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, clone(item)]));
  return value;
}

// Deliberately simple full-array sorting/slicing; no database or production imports.
function createReference(mutant) {
  let rows = [];
  return {
    defineSpec, PaginationError,
    seed: async (docs) => { rows = clone(docs); },
    insert: async (docs) => { rows.push(...clone(docs)); },
    remove: async (ids) => { rows = rows.filter((row) => !ids.includes(row._id)); },
    close: async () => {},
    async paginate({ spec, request = {}, baseScope, filter }) {
      defineSpec(spec);
      const sort = request.sort ?? spec.defaultSort.by;
      const order = request.order ?? spec.defaultSort.order;
      const limit = request.limit ?? spec.limit.default;
      if (!spec.sortable[sort] || !['asc', 'desc'].includes(order)) fail('INVALID_SORT');
      if (!Number.isInteger(limit) || limit < 1 || limit > spec.limit.max) fail('INVALID_LIMIT');
      if (request.cursor && request.anchor) fail('CURSOR_AND_ANCHOR');
      const field = spec.sortable[sort];
      const sign = order === 'asc' ? 1 : -1;
      const collator = field.collation && new Intl.Collator(field.collation.locale, { sensitivity: 'accent' });
      const compareValue = (a, b) => field.type === 'string' && collator ? collator.compare(a, b) : a < b ? -1 : a > b ? 1 : 0;
      const compare = (a, b) => sign * (compareValue(a[field.field], b[field.field]) ||
        (mutant === 'missing-tie-breaker' ? 0 : a._id < b._id ? -1 : a._id > b._id ? 1 : 0));
      let cursor;
      if (request.cursor !== undefined) {
        try {
          if (request.cursor.length > 512 || !/^[A-Za-z0-9_-]+$/.test(request.cursor)) fail('INVALID_CURSOR');
          cursor = JSON.parse(Buffer.from(request.cursor, 'base64url').toString('utf8'));
          if (cursor.v !== 1 || !['after', 'before'].includes(cursor.d) ||
              !Array.isArray(cursor.k) || cursor.k.length !== 2 ||
              !cursor.k[0]?.type || typeof cursor.k[1] !== 'string') fail('INVALID_CURSOR');
        } catch { fail('INVALID_CURSOR'); }
        if (cursor.s !== sort || cursor.o !== order || cursor.h !== hash(filter)) fail('CURSOR_MISMATCH');
        if (cursor.k[0].type !== field.type) fail('INVALID_CURSOR');
      }
      const allowed = rows.filter((row) => matches(row, baseScope));
      const sorted = allowed.filter((row) => matches(row, filter)).sort(compare);
      let direction = 'first';
      let start = 0;
      let end = sorted.length;
      let items;
      let hasNext;
      let hasPrev;
      if (cursor) {
        direction = cursor.d;
        const value = cursor.k[0].value;
        const marker = { [field.field]: field.type === 'date' ? new Date(value) : value, _id: cursor.k[1] };
        if (direction === 'after') {
          start = sorted.findIndex((row) => compare(row, marker) > 0);
          if (start >= 0) {
            items = sorted.slice(start, start + limit);
            hasNext = mutant === 'off-by-one' ? sorted.length - start >= limit : sorted.length - start > limit;
            hasPrev = items.length > 0;
          } else {
            // Fallback: nearest preceding rows, inclusive of marker
            const afterEnd = sorted.findIndex((row) => compare(row, marker) > 0);
            const fallbackEnd = afterEnd < 0 ? sorted.length : afterEnd;
            const fallbackStart = Math.max(0, fallbackEnd - limit);
            items = sorted.slice(fallbackStart, fallbackEnd);
            hasNext = false;
            hasPrev = fallbackStart > 0 && items.length > 0;
          }
        } else {
          end = sorted.findIndex((row) => compare(row, marker) >= 0);
          if (end < 0) end = sorted.length;
          if (end > 0) {
            start = Math.max(0, end - limit);
            items = sorted.slice(start, end);
            hasNext = items.length > 0;
            hasPrev = mutant === 'off-by-one' ? start >= 0 && items.length === limit : start > 0;
          } else {
            // Fallback: nearest following rows, inclusive of marker
            const fallbackStart = sorted.findIndex((row) => compare(row, marker) >= 0);
            if (fallbackStart >= 0) {
              items = sorted.slice(fallbackStart, fallbackStart + limit);
              hasNext = sorted.length - fallbackStart > limit;
              hasPrev = false;
            } else {
              items = [];
              hasNext = false;
              hasPrev = false;
            }
          }
        }
      } else {
        if (request.anchor) {
          const marker = allowed.find((row) => row._id === request.anchor);
          if (marker) {
            direction = 'anchor';
            start = sorted.findIndex((row) => mutant === 'exclusive-anchor' ? compare(row, marker) > 0 : compare(row, marker) >= 0);
            if (start < 0) start = Math.max(0, sorted.length - limit);
          }
        }
        items = sorted.slice(start, Math.min(end, start + limit));
        const overflow = mutant === 'off-by-one' ? sorted.length - start >= limit : sorted.length - start > limit;
        hasNext = overflow && items.length > 0;
        hasPrev = direction === 'anchor' ? start > 0 && items.length > 0 : false;
      }
      const encode = (row, d) => row ? Buffer.from(JSON.stringify({
        v: 1, s: sort, o: order, d,
        k: [{ type: field.type, value: row[field.field] }, row._id], h: hash(filter),
      })).toString('base64url') : null;
      return {
        items: clone(items),
        pageInfo: { limit, hasNext, hasPrev,
          nextCursor: hasNext ? encode(items.at(-1), 'after') : null,
          prevCursor: hasPrev ? encode(items[0], 'before') : null },
      };
    },
  };
}
module.exports = { createReference };

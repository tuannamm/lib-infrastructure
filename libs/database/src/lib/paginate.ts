import { Types, type Model } from 'mongoose';
import { getActiveTransactionSession } from './unit-of-work';
import {
  PaginationError,
  buildSeekPredicate,
  computeFilterHash,
  decodeCursor,
  encodeCursor,
  getFieldValue,
  resolvePageRequest,
  type ComparisonOp,
  type ListSpec,
  type Page,
  type PageRequest,
  type SeekPredicate,
  type SortFieldValue,
  type SortOrder,
  type SortableColumn,
} from '@lib-infrastructure/pagination';

export interface PaginateOptions<TResult = any, TDoc = any> {
  spec: ListSpec<any, any>;
  request?: PageRequest;
  baseScope?: Record<string, unknown>;
  filter?: Record<string, unknown>;
  /**
   * Optional caller/route-fixed parameters (e.g. route discriminator, path `projectId`)
   * bound into the cursor's `filterHash` without altering the MongoDB query or hashing
   * server-derived authorization scope (`baseScope`).
   */
  routeScope?: Record<string, unknown>;
  map?: (doc: TDoc) => TResult;
}

const HEX24_RE = /^[a-fA-F0-9]{24}$/;

export function isObjectIdModel(model: Model<any>): boolean {
  const idPath = model.schema?.path?.('_id') as
    | { instance?: string }
    | undefined;
  return idPath?.instance === 'ObjectId' || idPath?.instance === 'ObjectID';
}

export function cleanFilter(
  filter?: Record<string, unknown>,
): Record<string, unknown> | null {
  if (!filter) return null;
  const cleaned: Record<string, unknown> = {};
  let hasKeys = false;
  for (const [key, value] of Object.entries(filter)) {
    if (value !== undefined) {
      cleaned[key] = value;
      hasKeys = true;
    }
  }
  return hasKeys ? cleaned : null;
}

export function combineClauses(
  ...clauses: Array<Record<string, unknown> | null>
): Record<string, unknown> {
  const active = clauses.filter(
    (clause): clause is Record<string, unknown> =>
      clause !== null && Object.keys(clause).length > 0,
  );
  if (active.length === 0) return {};
  if (active.length === 1) return active[0];
  return { $and: active };
}

export function buildMongoSort(
  field: string,
  order: SortOrder,
): Record<string, 1 | -1> {
  const dir: 1 | -1 = order === 'asc' ? 1 : -1;
  if (field === '_id') return { _id: dir };
  return { [field]: dir, _id: dir };
}

function toMongoOp(op: ComparisonOp): '$gt' | '$gte' | '$lt' | '$lte' {
  return `$${op}` as '$gt' | '$gte' | '$lt' | '$lte';
}

export const MAX_FLAT_OR_BRANCHES = 64;

function extractTopLevelOrGroups(
  clauses: Array<Record<string, unknown> | null>,
): {
  common: Record<string, unknown>[];
  orGroups: Record<string, unknown>[][];
} {
  const common: Record<string, unknown>[] = [];
  const orGroups: Record<string, unknown>[][] = [];

  const visit = (clause: Record<string, unknown> | null): void => {
    if (!clause) return;
    const entries = Object.entries(clause);
    if (entries.length === 0) return;
    const rest: Record<string, unknown> = {};
    let hasRest = false;
    for (const [key, value] of entries) {
      if (key === '$and' && Array.isArray(value)) {
        for (const child of value) {
          if (child && typeof child === 'object' && !Array.isArray(child)) {
            visit(child as Record<string, unknown>);
          }
        }
      } else if (
        key === '$or' &&
        Array.isArray(value) &&
        value.length > 0 &&
        value.every(
          (branch) =>
            branch !== null &&
            typeof branch === 'object' &&
            !Array.isArray(branch),
        )
      ) {
        orGroups.push(value as Record<string, unknown>[]);
      } else {
        rest[key] = value;
        hasRest = true;
      }
    }
    if (hasRest) common.push(rest);
  };

  for (const clause of clauses) {
    visit(clause);
  }
  return { common, orGroups };
}

export function buildSeekQuery(
  scopeClause: Record<string, unknown> | null,
  filterClause: Record<string, unknown> | null,
  predicate: SeekPredicate,
  mongoId: unknown,
): Record<string, unknown> {
  const tieOp = toMongoOp(predicate.tieOp);
  if (predicate.field === '_id') {
    return combineClauses(scopeClause, filterClause, {
      _id: { [tieOp]: mongoId },
    });
  }
  const fieldOp = toMongoOp(predicate.fieldOp);
  const seekBranches: Record<string, unknown>[] = [
    { [predicate.field]: { [fieldOp]: predicate.value } },
    {
      [predicate.field]: { $gte: predicate.value, $lte: predicate.value },
      _id: { [tieOp]: mongoId },
    },
  ];
  // Distributing scope & filter (including any top-level filter/scope $or) into one flat
  // top-level $or lets MongoDB's subplanner use SORT_MERGE over indexed IXSCAN branches
  // without an in-memory SORT (MongoDB does not subplan nested $or inside $or).
  // Expressing the tie equality as {$gte: v, $lte: v} keeps tight [v, v] index bounds
  // while preventing MongoDB's subplanner from shortcutting to a single-field unique
  // index (which lacks _id and would otherwise trigger an in-memory SORT).
  const { common, orGroups } = extractTopLevelOrGroups([
    scopeClause,
    filterClause,
  ]);
  if (orGroups.length > 0) {
    let productSize = 1;
    for (const group of orGroups) {
      productSize *= group.length;
      if (productSize * seekBranches.length > MAX_FLAT_OR_BRANCHES) break;
    }
    if (productSize * seekBranches.length <= MAX_FLAT_OR_BRANCHES) {
      let combos: Record<string, unknown>[][] = [[]];
      for (const group of orGroups) {
        const next: Record<string, unknown>[][] = [];
        for (const combo of combos) {
          for (const branch of group) {
            next.push([...combo, branch]);
          }
        }
        combos = next;
      }
      const flatBranches: Record<string, unknown>[] = [];
      for (const combo of combos) {
        for (const seekBranch of seekBranches) {
          flatBranches.push(combineClauses(...common, ...combo, seekBranch));
        }
      }
      return { $or: flatBranches };
    }
  }
  return {
    $or: seekBranches.map((seekBranch) =>
      combineClauses(scopeClause, filterClause, seekBranch),
    ),
  };
}

export function serializeId(rawId: unknown): string {
  if (typeof rawId === 'string') return rawId;
  if (
    rawId &&
    typeof rawId === 'object' &&
    'toHexString' in rawId &&
    typeof (rawId as { toHexString?: unknown }).toHexString === 'function'
  ) {
    return (rawId as { toHexString(): string }).toHexString();
  }
  if (rawId !== undefined && rawId !== null) return String(rawId);
  throw new Error('Persisted document is missing _id');
}

export function parseMongoId(
  model: Model<any>,
  id: string,
  strict: boolean,
): unknown {
  if (!isObjectIdModel(model)) return id;
  if (HEX24_RE.test(id)) return new Types.ObjectId(id);
  if (strict) {
    throw new PaginationError(
      'INVALID_CURSOR',
      'Cursor id is not a valid ObjectId',
    );
  }
  return null;
}

/**
 * Reads and validates the sort field from a persisted document.
 * Throws plain `Error` (server internal 500, never client 400) when persisted data violates D8.
 */
export function extractSortValue(
  doc: Record<string, unknown>,
  column: SortableColumn,
): SortFieldValue {
  const raw = getFieldValue(doc, column.field);
  if (raw === null || raw === undefined) {
    throw new Error(
      `Persisted document is missing non-nullable sort field "${column.field}"`,
    );
  }
  if (column.type === 'date') {
    const isDate =
      raw instanceof Date ||
      Object.prototype.toString.call(raw) === '[object Date]';
    if (!isDate || Number.isNaN((raw as Date).getTime())) {
      throw new Error(
        `Persisted sort field "${column.field}" expected a Date value`,
      );
    }
    return raw as Date;
  }
  if (column.type === 'number') {
    if (typeof raw !== 'number' || !Number.isFinite(raw)) {
      throw new Error(
        `Persisted sort field "${column.field}" expected a finite number`,
      );
    }
    return raw;
  }
  if (typeof raw !== 'string') {
    throw new Error(`Persisted sort field "${column.field}" expected a string`);
  }
  return raw;
}

export async function paginate<TResult = any, TDoc = any>(
  model: Model<any>,
  options: PaginateOptions<TResult, TDoc>,
): Promise<Page<TResult>> {
  const { spec, request, baseScope, filter, routeScope, map } = options;
  const resolved = resolvePageRequest(spec, request);
  const cleanedRouteScope = cleanFilter(routeScope);
  const filterHash = cleanedRouteScope
    ? computeFilterHash({
        $filter: cleanFilter(filter) ?? {},
        $route: cleanedRouteScope,
      })
    : computeFilterHash(filter);
  const scopeClause = cleanFilter(baseScope);
  const filterClause = cleanFilter(filter);
  const collation = resolved.column.collation;

  const runQuery = async (
    query: Record<string, unknown>,
    sortOrder: SortOrder,
    queryLimit: number,
    projection?: Record<string, 1>,
  ): Promise<Record<string, unknown>[]> => {
    let q = model
      .find(query, projection)
      .sort(buildMongoSort(resolved.column.field, sortOrder))
      .limit(queryLimit);
    const session = getActiveTransactionSession(model.db);
    if (session) q = q.session(session);
    if (collation) q = q.collation(collation);
    return (await q.lean().exec()) as Record<string, unknown>[];
  };

  const buildPage = (
    docs: Record<string, unknown>[],
    hasNext: boolean,
    hasPrev: boolean,
  ): Page<TResult> => {
    const first = docs.length > 0 ? docs[0] : null;
    const last = docs.length > 0 ? docs[docs.length - 1] : null;

    // Enforce the plan §2.3 invariant by construction:
    // nextCursor !== null iff hasNext, prevCursor !== null iff hasPrev.
    const effectiveHasNext = hasNext && last !== null;
    const effectiveHasPrev = hasPrev && first !== null;

    const nextCursor = effectiveHasNext
      ? encodeCursor({
          spec,
          sort: resolved.sortKey,
          order: resolved.order,
          direction: 'after',
          value: extractSortValue(last, resolved.column),
          id: serializeId(last._id),
          filterHash,
        })
      : null;

    const prevCursor = effectiveHasPrev
      ? encodeCursor({
          spec,
          sort: resolved.sortKey,
          order: resolved.order,
          direction: 'before',
          value: extractSortValue(first, resolved.column),
          id: serializeId(first._id),
          filterHash,
        })
      : null;

    const items = map
      ? docs.map((doc) => map(doc as TDoc))
      : (docs as unknown as TResult[]);

    return {
      items,
      pageInfo: {
        limit: resolved.limit,
        hasNext: effectiveHasNext,
        hasPrev: effectiveHasPrev,
        nextCursor,
        prevCursor,
      },
    };
  };

  // Mode 1: cursor seek (after / before), with inclusive opposite-direction fallback when empty (§2.3 step 6)
  if (resolved.cursor !== undefined) {
    const decoded = decodeCursor(resolved.cursor, {
      spec,
      sort: resolved.sortKey,
      order: resolved.order,
      filterHash,
    });
    const mongoId = parseMongoId(model, decoded.id, true);
    const predicate = buildSeekPredicate({
      field: resolved.column.field,
      value: decoded.value,
      id: decoded.id,
      order: resolved.order,
      direction: decoded.direction,
      inclusive: false,
    });
    const query = buildSeekQuery(scopeClause, filterClause, predicate, mongoId);
    const rows = await runQuery(query, predicate.queryOrder, resolved.limit + 1);

    if (rows.length > 0) {
      const hasMore = rows.length > resolved.limit;
      const pageRows = hasMore ? rows.slice(0, resolved.limit) : rows;
      if (predicate.reverseResults) pageRows.reverse();

      if (decoded.direction === 'after') {
        return buildPage(pageRows, hasMore, true);
      }
      return buildPage(pageRows, true, hasMore);
    }

    // Empty cursor page fallback (B1 / plan §2.3 step 6):
    // - 'after' empty -> nearest preceding rows (inclusive of cursor key if it still exists)
    // - 'before' empty -> nearest following rows (inclusive of cursor key if it still exists)
    const fallbackDirection =
      decoded.direction === 'after' ? 'before' : 'after';
    const fallbackPredicate = buildSeekPredicate({
      field: resolved.column.field,
      value: decoded.value,
      id: decoded.id,
      order: resolved.order,
      direction: fallbackDirection,
      inclusive: true,
    });
    const fallbackQuery = buildSeekQuery(
      scopeClause,
      filterClause,
      fallbackPredicate,
      mongoId,
    );
    const fallbackRows = await runQuery(
      fallbackQuery,
      fallbackPredicate.queryOrder,
      resolved.limit + 1,
    );
    const hasMoreOpposite = fallbackRows.length > resolved.limit;
    const pageRows = hasMoreOpposite
      ? fallbackRows.slice(0, resolved.limit)
      : fallbackRows;
    if (fallbackPredicate.reverseResults) pageRows.reverse();

    if (decoded.direction === 'after') {
      return buildPage(pageRows, false, hasMoreOpposite);
    }
    return buildPage(pageRows, hasMoreOpposite, false);
  }

  // Mode 2: anchor seek (D4, plan section 2.3)
  if (resolved.anchor !== undefined) {
    const anchorMongoId =
      typeof resolved.anchor === 'string' && resolved.anchor.length > 0
        ? parseMongoId(model, resolved.anchor, false)
        : null;
    let anchorDoc: Record<string, unknown> | null = null;
    if (anchorMongoId !== null) {
      // Base scope ONLY (permissions, deletedAt: null); never user filter.
      const anchorQuery = combineClauses(scopeClause, { _id: anchorMongoId });
      const anchorSession = getActiveTransactionSession(model.db);
      let anchorFind = model.findOne(anchorQuery, {
        _id: 1,
        [resolved.column.field]: 1,
      });
      if (anchorSession) anchorFind = anchorFind.session(anchorSession);
      anchorDoc = (await anchorFind
        .lean()
        .exec()) as Record<string, unknown> | null;
    }

    if (anchorDoc) {
      const anchorValue = extractSortValue(anchorDoc, resolved.column);
      const anchorIdStr = serializeId(anchorDoc._id);

      const forwardPredicate = buildSeekPredicate({
        field: resolved.column.field,
        value: anchorValue,
        id: anchorIdStr,
        order: resolved.order,
        direction: 'after',
        inclusive: true,
      });
      const forwardQuery = buildSeekQuery(
        scopeClause,
        filterClause,
        forwardPredicate,
        anchorDoc._id,
      );
      const forwardRows = await runQuery(
        forwardQuery,
        forwardPredicate.queryOrder,
        resolved.limit + 1,
      );

      const backwardPredicate = buildSeekPredicate({
        field: resolved.column.field,
        value: anchorValue,
        id: anchorIdStr,
        order: resolved.order,
        direction: 'before',
        inclusive: false,
      });
      const backwardQuery = buildSeekQuery(
        scopeClause,
        filterClause,
        backwardPredicate,
        anchorDoc._id,
      );

      if (forwardRows.length > 0) {
        const hasNext = forwardRows.length > resolved.limit;
        const pageRows = hasNext
          ? forwardRows.slice(0, resolved.limit)
          : forwardRows;
        const probeRows = await runQuery(
          backwardQuery,
          backwardPredicate.queryOrder,
          1,
          { _id: 1 },
        );
        return buildPage(pageRows, hasNext, probeRows.length > 0);
      }

      // Anchor was filtered out and lies past the end of the filtered set:
      // land on the nearest preceding items rather than returning an empty page.
      const backwardRows = await runQuery(
        backwardQuery,
        backwardPredicate.queryOrder,
        resolved.limit + 1,
      );
      const hasPrev = backwardRows.length > resolved.limit;
      const pageRows = hasPrev
        ? backwardRows.slice(0, resolved.limit)
        : backwardRows;
      pageRows.reverse();
      return buildPage(pageRows, false, hasPrev);
    }
    // Anchor not found or inaccessible -> fall back to first page.
  }

  // Mode 3: first page
  const query = combineClauses(scopeClause, filterClause);
  const rows = await runQuery(query, resolved.order, resolved.limit + 1);
  const hasNext = rows.length > resolved.limit;
  const pageRows = hasNext ? rows.slice(0, resolved.limit) : rows;
  return buildPage(pageRows, hasNext, false);
}

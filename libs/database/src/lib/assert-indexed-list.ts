import { Types, type Model } from 'mongoose';
import {
  buildSeekPredicate,
  getFieldValue,
  type ListSpec,
  type SortFieldValue,
  type SortOrder,
  type SortableColumn,
} from '@lib-infrastructure/pagination';
import {
  MAX_FLAT_OR_BRANCHES,
  buildMongoSort,
  buildSeekQuery,
  cleanFilter,
  combineClauses,
  extractSortValue,
  isObjectIdModel,
  serializeId,
} from './paginate';

/**
 * Default fixed allowance added to `limit + 1` for `totalKeysExamined` and `totalDocsExamined`.
 *
 * Keyset seek uses a 2-branch `$or` (`{ f: { $gt/$lt: v } }` OR `{ f: { $gte: v, $lte: v }, _id: { $gt/$lt: id } }`),
 * which MongoDB plans as `SORT_MERGE` over two `IXSCAN` branches. Each additional `IXSCAN`
 * branch may examine 1–2 lookahead/EOF keys beyond the returned `limit + 1` keys (up to 4
 * branches when combined with a 2-branch filter `$or` such as participant membership).
 * Adding a fixed constant of 4 accommodates this O(1) `SORT_MERGE` overhead while still failing
 * immediately on missing indexes, unindexed filters, or linear scans.
 */
export const DEFAULT_OR_KEY_ALLOWANCE = 4;

export interface AssertIndexedListOptions {
  /**
   * Optional server-enforced baseScope (for example `{ deletedAt: null }`) included in every explained query.
   */
  baseScope?: Record<string, unknown>;
  /**
   * Sample filter values or custom Mongo filter builders keyed by `spec.filters` names.
   * When omitted for a key, a sample value is inferred from a document in the collection or the schema.
   */
  sampleFilters?: Record<
    string,
    unknown | ((shape: readonly string[]) => Record<string, unknown>)
  >;
  /**
   * Page limit used during explain checks (defaults to `Math.min(spec.limit.default, 10)`).
   */
  limit?: number;
  /**
   * Fixed extra key-examination allowance for `$or` / `SORT_MERGE` branches
   * (defaults to `DEFAULT_OR_KEY_ALLOWANCE = 4`).
   */
  orKeyAllowance?: number;
  /**
   * By default `assertIndexedList` requires every explained shape to return `>= limit + 1`
   * documents on the first page and `>= 1` document on the cursor page so empty or under-seeded
   * fixtures cannot pass vacuously. Set `true` only when deliberately testing empty collections.
   */
  allowUnderSeeded?: boolean;
}

interface CollectedPlan {
  stages: Set<string>;
  ixScanKeyPatterns: Array<Record<string, unknown>>;
}

function collectPlanInfo(node: unknown, out: CollectedPlan): void {
  if (!node || typeof node !== 'object') return;
  const obj = node as Record<string, unknown>;
  if (typeof obj.stage === 'string') {
    out.stages.add(obj.stage);
    if (
      obj.stage === 'IXSCAN' &&
      obj.keyPattern &&
      typeof obj.keyPattern === 'object'
    ) {
      out.ixScanKeyPatterns.push(obj.keyPattern as Record<string, unknown>);
    }
  }
  if (obj.queryPlan) collectPlanInfo(obj.queryPlan, out);
  if (obj.winningPlan) collectPlanInfo(obj.winningPlan, out);
  if (obj.inputStage) collectPlanInfo(obj.inputStage, out);
  if (Array.isArray(obj.inputStages)) {
    for (const child of obj.inputStages) collectPlanInfo(child, out);
  }
  if (Array.isArray(obj.shards)) {
    for (const shard of obj.shards) collectPlanInfo(shard, out);
  }
}

/**
 * Extracts concrete non-operator field names from a filter clause.
 * Returns `requiredFields` (must appear in every IXSCAN keyPattern) and
 * `orFieldSets` (each `$or` group requires every IXSCAN to cover at least one branch's fields).
 */
function hasNestedOr(node: unknown, insideOr = false): boolean {
  if (!node || typeof node !== 'object') return false;
  if (Array.isArray(node)) {
    return node.some((item) => hasNestedOr(item, insideOr));
  }
  for (const [key, value] of Object.entries(node as Record<string, unknown>)) {
    if (key === '$or') {
      if (insideOr) return true;
      if (hasNestedOr(value, true)) return true;
    } else if (hasNestedOr(value, insideOr)) {
      return true;
    }
  }
  return false;
}

function extractFilterFields(clause: Record<string, unknown> | null): {
  requiredFields: Set<string>;
  orFieldSets: Array<Array<string[]>>;
} {
  const requiredFields = new Set<string>();
  const orFieldSets: Array<Array<string[]>> = [];

  const visit = (node: Record<string, unknown>) => {
    for (const [key, value] of Object.entries(node)) {
      if (key === '$and' && Array.isArray(value)) {
        for (const sub of value) {
          if (sub && typeof sub === 'object')
            visit(sub as Record<string, unknown>);
        }
      } else if (key === '$or' && Array.isArray(value)) {
        const branches: string[][] = [];
        for (const branch of value) {
          if (branch && typeof branch === 'object') {
            const branchKeys = Object.keys(branch as Record<string, unknown>).filter(
              (k) => !k.startsWith('$'),
            );
            if (branchKeys.length > 0) branches.push(branchKeys);
          }
        }
        if (branches.length > 0) orFieldSets.push(branches);
      } else if (!key.startsWith('$')) {
        requiredFields.add(key);
      }
    }
  };

  if (clause) visit(clause);
  return { requiredFields, orFieldSets };
}

function synthesizeFilterValue(model: Model<any>, key: string): unknown {
  const path = model.schema?.path?.(key) as { instance?: string } | undefined;
  switch (path?.instance) {
    case 'Number':
      return 1;
    case 'Date':
      return new Date('2026-01-01T00:00:00.000Z');
    case 'Boolean':
      return false;
    case 'ObjectId':
    case 'ObjectID':
      return new Types.ObjectId('000000000000000000000001');
    default:
      return '__sample__';
  }
}

function synthesizeSortValue(column: SortableColumn): SortFieldValue {
  switch (column.type) {
    case 'number':
      return 1;
    case 'date':
      return new Date('2026-01-01T00:00:00.000Z');
    case 'string':
      return 'm';
  }
}

function buildShapeFilter(
  model: Model<any>,
  shape: readonly string[],
  sampleDoc: Record<string, unknown> | null,
  sampleFilters?: AssertIndexedListOptions['sampleFilters'],
): Record<string, unknown> | null {
  const clauses: Record<string, unknown>[] = [];
  for (const key of shape) {
    const custom = sampleFilters?.[key];
    if (typeof custom === 'function') {
      const built = (
        custom as (s: readonly string[]) => Record<string, unknown>
      )(shape);
      const cleaned = cleanFilter(built);
      if (cleaned) clauses.push(cleaned);
    } else if (custom !== undefined) {
      clauses.push({ [key]: custom });
    } else if (sampleDoc && getFieldValue(sampleDoc, key) !== undefined) {
      clauses.push({ [key]: getFieldValue(sampleDoc, key) });
    } else {
      clauses.push({ [key]: synthesizeFilterValue(model, key) });
    }
  }
  return clauses.length === 0 ? null : combineClauses(...clauses);
}

/**
 * Verifies via MongoDB `explain('executionStats')` that every combination of
 * `spec.indexedShapes × Object.keys(spec.sortable) × ['asc', 'desc'] × ['first', 'cursor']`
 * uses an `IXSCAN` covering every declared filter key plus `(sortField, _id)`, performs no
 * in-memory `SORT`, examines at most `limit + 1 + orKeyAllowance` keys and documents, and
 * (unless `allowUnderSeeded` is true) exercises populated first and cursor pages.
 */
export async function assertIndexedList(
  model: Model<any>,
  spec: ListSpec<any, any>,
  options: AssertIndexedListOptions = {},
): Promise<void> {
  if (!spec.indexedShapes || spec.indexedShapes.length === 0) {
    throw new Error(
      'assertIndexedList requires spec.indexedShapes to contain at least one shape (use [[]] for unfiltered lists)',
    );
  }

  const limit = options.limit ?? Math.min(spec.limit.default, 10);
  const allowance = options.orKeyAllowance ?? DEFAULT_OR_KEY_ALLOWANCE;
  const maxAllowedKeys = limit + 1 + allowance;
  const allowUnderSeeded = options.allowUnderSeeded === true;
  const scopeClause = cleanFilter(options.baseScope);
  const sampleDoc = (await model
    .findOne(scopeClause ?? {})
    .lean()
    .exec()) as Record<string, unknown> | null;

  const sortEntries = Object.entries(spec.sortable) as Array<
    [string, SortableColumn]
  >;
  const orders: readonly SortOrder[] = ['asc', 'desc'];
  const failures: string[] = [];

  for (const shape of spec.indexedShapes) {
    const shapeLabel = `[${shape.join(', ')}]`;
    const filterClause = buildShapeFilter(
      model,
      shape,
      sampleDoc,
      options.sampleFilters,
    );
    const expectedFilterFields = extractFilterFields(filterClause);
    const baseQuery = combineClauses(scopeClause, filterClause);

    for (const [sortKey, column] of sortEntries) {
      for (const order of orders) {
        const mongoSort = buildMongoSort(column.field, order);

        // 1) First page explain
        const firstLabel = `${shapeLabel} sort=${sortKey} order=${order} phase=first`;
        if (hasNestedOr(baseQuery)) {
          failures.push(`${firstLabel}: nested $or detected in query`);
        }
        let firstQ = model.find(baseQuery).sort(mongoSort).limit(limit + 1);
        if (column.collation) firstQ = firstQ.collation(column.collation);
        const firstExplain = (await firstQ.explain('executionStats')) as Record<
          string,
          any
        >;
        checkExplain(
          firstExplain,
          firstLabel,
          {
            maxAllowedKeys,
            minReturned: allowUnderSeeded ? 0 : limit + 1,
            sortField: column.field,
            expectedFilterFields,
          },
          failures,
        );

        // 2) Cursor page explain (use a real doc from the first page when available)
        let sampleRowsQ = model
          .find(baseQuery, { _id: 1, [column.field]: 1 })
          .sort(mongoSort)
          .limit(limit);
        if (column.collation)
          sampleRowsQ = sampleRowsQ.collation(column.collation);
        const sampleRows = (await sampleRowsQ.lean().exec()) as Record<
          string,
          unknown
        >[];

        const cursorDoc =
          sampleRows.length > 0 ? sampleRows[sampleRows.length - 1] : null;
        const cursorValue = cursorDoc
          ? extractSortValue(cursorDoc, column)
          : synthesizeSortValue(column);
        const cursorMongoId = cursorDoc
          ? cursorDoc._id
          : isObjectIdModel(model)
            ? new Types.ObjectId('000000000000000000000001')
            : '00000000-0000-4000-8000-000000000001';
        const cursorIdStr = serializeId(cursorMongoId);

        const predicate = buildSeekPredicate({
          field: column.field,
          value: cursorValue,
          id: cursorIdStr,
          order,
          direction: 'after',
          inclusive: false,
        });
        const cursorQuery = buildSeekQuery(
          scopeClause,
          filterClause,
          predicate,
          cursorMongoId,
        );

        const cursorLabel = `${shapeLabel} sort=${sortKey} order=${order} phase=cursor`;
        if (hasNestedOr(cursorQuery)) {
          failures.push(
            `${cursorLabel}: nested $or detected in cursor query (exceeds MAX_FLAT_OR_BRANCHES=${MAX_FLAT_OR_BRANCHES})`,
          );
        }
        if (
          Array.isArray(cursorQuery.$or) &&
          cursorQuery.$or.length > MAX_FLAT_OR_BRANCHES
        ) {
          failures.push(
            `${cursorLabel}: cursor query has ${cursorQuery.$or.length} $or branches exceeding MAX_FLAT_OR_BRANCHES=${MAX_FLAT_OR_BRANCHES}`,
          );
        }

        let cursorQ = model.find(cursorQuery).sort(mongoSort).limit(limit + 1);
        if (column.collation) cursorQ = cursorQ.collation(column.collation);
        const cursorExplain = (await cursorQ.explain(
          'executionStats',
        )) as Record<string, any>;
        checkExplain(
          cursorExplain,
          cursorLabel,
          {
            maxAllowedKeys,
            minReturned: allowUnderSeeded ? 0 : 1,
            sortField: column.field,
            expectedFilterFields,
          },
          failures,
        );
      }
    }
  }

  if (failures.length > 0) {
    throw new Error(
      `assertIndexedList failed on collection "${model.collection.name}":\n- ${failures.join('\n- ')}`,
    );
  }
}

function checkExplain(
  explain: Record<string, any>,
  label: string,
  expectations: {
    maxAllowedKeys: number;
    minReturned: number;
    sortField: string;
    expectedFilterFields: {
      requiredFields: Set<string>;
      orFieldSets: Array<Array<string[]>>;
    };
  },
  failures: string[],
): void {
  const planInfo: CollectedPlan = {
    stages: new Set<string>(),
    ixScanKeyPatterns: [],
  };
  collectPlanInfo(explain.queryPlanner?.winningPlan, planInfo);
  const { stages, ixScanKeyPatterns } = planInfo;
  const execStats = explain.executionStats;

  const reasons: string[] = [];
  if (!execStats || typeof execStats !== 'object') {
    reasons.push('missing executionStats in explain output');
  }
  const totalKeysExamined = execStats?.totalKeysExamined;
  const totalDocsExamined = execStats?.totalDocsExamined;
  const nReturned = execStats?.nReturned;

  if (
    typeof totalKeysExamined !== 'number' ||
    !Number.isFinite(totalKeysExamined)
  ) {
    reasons.push('executionStats.totalKeysExamined is missing or non-finite');
  }
  if (
    typeof totalDocsExamined !== 'number' ||
    !Number.isFinite(totalDocsExamined)
  ) {
    reasons.push('executionStats.totalDocsExamined is missing or non-finite');
  }
  if (typeof nReturned !== 'number' || !Number.isFinite(nReturned)) {
    reasons.push('executionStats.nReturned is missing or non-finite');
  }

  if (stages.has('SORT')) {
    reasons.push('in-memory SORT stage detected');
  }
  if (!stages.has('IXSCAN') || ixScanKeyPatterns.length === 0) {
    reasons.push(`missing IXSCAN (stages: ${[...stages].join(', ')})`);
  }
  if (stages.has('COLLSCAN')) {
    reasons.push('COLLSCAN stage detected');
  }

  // Verify every IXSCAN covers all required filter keys, any $or filter branch, and (sortField, _id).
  for (const keyPattern of ixScanKeyPatterns) {
    for (const reqField of expectations.expectedFilterFields.requiredFields) {
      if (!Object.prototype.hasOwnProperty.call(keyPattern, reqField)) {
        reasons.push(
          `IXSCAN index ${JSON.stringify(keyPattern)} does not cover filter field "${reqField}"`,
        );
      }
    }
    for (const orBranches of expectations.expectedFilterFields.orFieldSets) {
      const coversOneBranch = orBranches.some((branchKeys) =>
        branchKeys.every((k) =>
          Object.prototype.hasOwnProperty.call(keyPattern, k),
        ),
      );
      if (!coversOneBranch) {
        reasons.push(
          `IXSCAN index ${JSON.stringify(keyPattern)} does not cover any $or filter branch`,
        );
      }
    }
    if (
      !Object.prototype.hasOwnProperty.call(keyPattern, expectations.sortField)
    ) {
      reasons.push(
        `IXSCAN index ${JSON.stringify(keyPattern)} does not cover sort field "${expectations.sortField}"`,
      );
    }
    if (!Object.prototype.hasOwnProperty.call(keyPattern, '_id')) {
      reasons.push(
        `IXSCAN index ${JSON.stringify(keyPattern)} does not include tie-breaker "_id"`,
      );
    }
  }

  if (
    typeof totalKeysExamined === 'number' &&
    totalKeysExamined > expectations.maxAllowedKeys
  ) {
    reasons.push(
      `totalKeysExamined=${totalKeysExamined} exceeds maxAllowed=${expectations.maxAllowedKeys}`,
    );
  }
  if (
    typeof totalDocsExamined === 'number' &&
    totalDocsExamined > expectations.maxAllowedKeys
  ) {
    reasons.push(
      `totalDocsExamined=${totalDocsExamined} exceeds maxAllowed=${expectations.maxAllowedKeys}`,
    );
  }
  if (
    typeof nReturned === 'number' &&
    nReturned < expectations.minReturned
  ) {
    reasons.push(
      `under-seeded fixture: nReturned=${nReturned} < required=${expectations.minReturned}`,
    );
  }

  if (reasons.length > 0) {
    failures.push(
      `${label}: ${reasons.join('; ')} [stages=${[...stages].join(',')}, keysExamined=${String(totalKeysExamined)}, docsExamined=${String(totalDocsExamined)}, nReturned=${String(nReturned)}]`,
    );
  }
}

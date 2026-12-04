import { PaginationError } from './errors';
import { isPlainObject } from './internal';
import type {
  CollationSpec,
  ListSpec,
  ListSpecConfig,
  PageRequest,
  ResolvedPageRequest,
  SortableColumn,
  SortFieldType,
  SortOrder,
} from './types';

export const ABSOLUTE_MAX_CURSOR_LENGTH = 4096;

// JSON envelope byte budget for {"v":1,"s":"...","o":"desc","d":"before","k":[{"t":"string","v":"..."},"<id>"],"h":"<22>"}
const CURSOR_ENVELOPE_BASE_BYTES = 76;
const CURSOR_MAX_ID_BYTES = 64;
const CURSOR_FILTER_HASH_BYTES = 22;
const CURSOR_NON_STRING_VALUE_BYTES = 32;

const VALID_TYPES: ReadonlySet<SortFieldType> = new Set([
  'string',
  'number',
  'date',
]);
const VALID_ORDERS: ReadonlySet<SortOrder> = new Set(['asc', 'desc']);
const VALID_CASE_FIRST = new Set(['upper', 'lower', 'off']);
const VALID_ALTERNATE = new Set(['non-ignorable', 'shifted']);
const VALID_MAX_VARIABLE = new Set(['punct', 'space']);
const VALID_COLLATION_KEYS = new Set([
  'locale',
  'strength',
  'caseLevel',
  'caseFirst',
  'numericOrdering',
  'alternate',
  'maxVariable',
  'backwards',
]);

function isCleanIdentifier(value: unknown): value is string {
  return (
    typeof value === 'string' &&
    value.length > 0 &&
    value.trim() === value &&
    !value.includes('\0')
  );
}

function isValidFieldPath(value: unknown): value is string {
  if (!isCleanIdentifier(value)) return false;
  const segments = value.split('.');
  return segments.every(
    (segment) => segment.length > 0 && !segment.startsWith('$'),
  );
}

function validateCollation(key: string, collation: unknown): CollationSpec {
  if (!isPlainObject(collation)) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation must be an object`,
    );
  }
  for (const prop of Object.keys(collation)) {
    if (!VALID_COLLATION_KEYS.has(prop)) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Sortable column "${key}" collation has unknown property "${prop}"`,
      );
    }
  }
  if (!isCleanIdentifier(collation.locale)) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation requires a non-empty locale`,
    );
  }
  if (
    collation.strength !== undefined &&
    (!Number.isInteger(collation.strength) ||
      (collation.strength as number) < 1 ||
      (collation.strength as number) > 5)
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation strength must be an integer between 1 and 5`,
    );
  }
  if (
    collation.caseLevel !== undefined &&
    typeof collation.caseLevel !== 'boolean'
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation caseLevel must be a boolean`,
    );
  }
  if (
    collation.caseFirst !== undefined &&
    !VALID_CASE_FIRST.has(collation.caseFirst as string)
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation caseFirst is invalid`,
    );
  }
  if (
    collation.numericOrdering !== undefined &&
    typeof collation.numericOrdering !== 'boolean'
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation numericOrdering must be a boolean`,
    );
  }
  if (
    collation.alternate !== undefined &&
    !VALID_ALTERNATE.has(collation.alternate as string)
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation alternate is invalid`,
    );
  }
  if (
    collation.maxVariable !== undefined &&
    !VALID_MAX_VARIABLE.has(collation.maxVariable as string)
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation maxVariable is invalid`,
    );
  }
  if (
    collation.backwards !== undefined &&
    typeof collation.backwards !== 'boolean'
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Sortable column "${key}" collation backwards must be a boolean`,
    );
  }
  const normalized: Record<string, unknown> = { locale: collation.locale };
  for (const prop of [
    'strength',
    'caseLevel',
    'caseFirst',
    'numericOrdering',
    'alternate',
    'maxVariable',
    'backwards',
  ] as const) {
    if (collation[prop] !== undefined) normalized[prop] = collation[prop];
  }
  return Object.freeze(normalized) as unknown as CollationSpec;
}

function computeMaxCursorLength(
  sortable: Record<string, SortableColumn>,
  name?: string,
): number {
  let maxSortKeyBytes = 0;
  let maxValueBytes = CURSOR_NON_STRING_VALUE_BYTES;
  for (const [key, col] of Object.entries(sortable)) {
    const keyBytes = Buffer.byteLength(JSON.stringify(key), 'utf8');
    if (keyBytes > maxSortKeyBytes) maxSortKeyBytes = keyBytes;
    if (col.type === 'string') {
      // Worst-case JSON string encoding is 6 bytes per UTF-16 code unit (\u00xx for ASCII control chars),
      // which also bounds 4-byte UTF-8 characters and 2-byte quote/backslash escapes.
      const strBytes = (col.maxLength as number) * 6;
      if (strBytes > maxValueBytes) maxValueBytes = strBytes;
    }
  }
  const listNameBytes =
    name !== undefined ? Buffer.byteLength(JSON.stringify(name), 'utf8') + 5 : 0;
  const maxJsonBytes =
    CURSOR_ENVELOPE_BASE_BYTES +
    listNameBytes +
    maxSortKeyBytes +
    maxValueBytes +
    CURSOR_MAX_ID_BYTES +
    CURSOR_FILTER_HASH_BYTES;
  return Math.ceil((maxJsonBytes * 4) / 3);
}

export function defineListSpec<
  TSortable extends Record<string, SortableColumn>,
  TFilterKey extends string = string,
>(
  config: ListSpecConfig<TSortable, TFilterKey>,
): ListSpec<TSortable, TFilterKey> {
  if (!isPlainObject(config)) {
    throw new PaginationError('INVALID_SPEC', 'List spec must be an object');
  }

  let name: string | undefined;
  if (config.name !== undefined) {
    if (!isCleanIdentifier(config.name)) {
      throw new PaginationError(
        'INVALID_SPEC',
        'List spec name must be a non-empty trimmed string',
      );
    }
    name = config.name;
  }

  if (!isPlainObject(config.sortable)) {
    throw new PaginationError(
      'INVALID_SPEC',
      'List spec sortable must be a non-empty object',
    );
  }

  const sortableKeys = Object.keys(config.sortable);
  if (sortableKeys.length === 0) {
    throw new PaginationError(
      'INVALID_SPEC',
      'List spec sortable must declare at least one column',
    );
  }

  const normalizedSortable: Record<string, SortableColumn> = {};
  for (const key of sortableKeys) {
    if (!isCleanIdentifier(key)) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Sortable key "${key}" must be a non-empty trimmed string`,
      );
    }
    const rawCol = config.sortable[key] as unknown;
    if (!isPlainObject(rawCol)) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Sortable column "${key}" must be an object`,
      );
    }
    if (!isValidFieldPath(rawCol.field)) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Sortable column "${key}" has invalid field path`,
      );
    }
    if (!VALID_TYPES.has(rawCol.type as SortFieldType)) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Sortable column "${key}" has unsupported type "${String(rawCol.type)}"`,
      );
    }
    if (rawCol.nullable !== undefined && rawCol.nullable !== false) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Sortable column "${key}" cannot be nullable`,
      );
    }

    let maxLength: number | undefined;
    if (rawCol.type === 'string') {
      if (
        typeof rawCol.maxLength !== 'number' ||
        !Number.isInteger(rawCol.maxLength) ||
        rawCol.maxLength < 1
      ) {
        throw new PaginationError(
          'INVALID_SPEC',
          `String sortable column "${key}" must declare a positive integer maxLength`,
        );
      }
      maxLength = rawCol.maxLength;
    } else if (rawCol.maxLength !== undefined) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Sortable column "${key}" maxLength is only valid for string columns`,
      );
    }

    let collation: CollationSpec | undefined;
    if (rawCol.collation !== undefined) {
      if (rawCol.type !== 'string') {
        throw new PaginationError(
          'INVALID_SPEC',
          `Sortable column "${key}" collation is only supported for string columns`,
        );
      }
      collation = validateCollation(key, rawCol.collation);
    }

    const col: SortableColumn = {
      field: rawCol.field,
      type: rawCol.type as SortFieldType,
      ...(maxLength !== undefined ? { maxLength } : {}),
      ...(collation ? { collation } : {}),
    };
    normalizedSortable[key] = Object.freeze(col);
  }

  const maxCursorLength = computeMaxCursorLength(normalizedSortable, name);
  if (maxCursorLength > ABSOLUTE_MAX_CURSOR_LENGTH) {
    throw new PaginationError(
      'INVALID_SPEC',
      `Computed maxCursorLength (${maxCursorLength}) exceeds absolute ceiling of ${ABSOLUTE_MAX_CURSOR_LENGTH}`,
    );
  }

  if (!isPlainObject(config.defaultSort)) {
    throw new PaginationError(
      'INVALID_SPEC',
      'List spec defaultSort must be an object',
    );
  }
  const defaultBy = config.defaultSort.by as unknown;
  if (
    typeof defaultBy !== 'string' ||
    !Object.prototype.hasOwnProperty.call(normalizedSortable, defaultBy)
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      `defaultSort.by "${String(defaultBy)}" must exist in sortable`,
    );
  }
  const defaultOrder = config.defaultSort.order as unknown;
  if (!VALID_ORDERS.has(defaultOrder as SortOrder)) {
    throw new PaginationError(
      'INVALID_SPEC',
      `defaultSort.order "${String(defaultOrder)}" must be "asc" or "desc"`,
    );
  }

  if (!isPlainObject(config.limit)) {
    throw new PaginationError(
      'INVALID_SPEC',
      'List spec limit must be an object',
    );
  }
  const defaultLimit = config.limit.default as unknown;
  const maxLimit = config.limit.max as unknown;
  if (
    typeof defaultLimit !== 'number' ||
    !Number.isInteger(defaultLimit) ||
    defaultLimit < 1
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      'limit.default must be a positive integer',
    );
  }
  if (
    typeof maxLimit !== 'number' ||
    !Number.isInteger(maxLimit) ||
    maxLimit < 1
  ) {
    throw new PaginationError(
      'INVALID_SPEC',
      'limit.max must be a positive integer',
    );
  }
  if (defaultLimit > maxLimit) {
    throw new PaginationError(
      'INVALID_SPEC',
      `limit.default (${defaultLimit}) must not exceed limit.max (${maxLimit})`,
    );
  }

  const rawFilters = config.filters ?? [];
  if (!Array.isArray(rawFilters)) {
    throw new PaginationError(
      'INVALID_SPEC',
      'List spec filters must be an array of strings',
    );
  }
  const filterSet = new Set<string>();
  const normalizedFilters: TFilterKey[] = [];
  for (const f of rawFilters) {
    if (!isCleanIdentifier(f)) {
      throw new PaginationError(
        'INVALID_SPEC',
        'Each filter key must be a non-empty trimmed string',
      );
    }
    if (filterSet.has(f)) {
      throw new PaginationError(
        'INVALID_SPEC',
        `Duplicate filter key "${f}" in list spec`,
      );
    }
    filterSet.add(f);
    normalizedFilters.push(f as TFilterKey);
  }

  const rawShapes = config.indexedShapes ?? [];
  if (!Array.isArray(rawShapes)) {
    throw new PaginationError(
      'INVALID_SPEC',
      'List spec indexedShapes must be an array of filter-key arrays',
    );
  }
  const normalizedShapes: readonly (readonly TFilterKey[])[] = rawShapes.map(
    (shape, idx) => {
      if (!Array.isArray(shape)) {
        throw new PaginationError(
          'INVALID_SPEC',
          `indexedShapes[${idx}] must be an array`,
        );
      }
      const seen = new Set<string>();
      const copy: TFilterKey[] = [];
      for (const key of shape) {
        if (typeof key !== 'string' || !filterSet.has(key)) {
          throw new PaginationError(
            'INVALID_SPEC',
            `indexedShapes[${idx}] references undeclared filter "${String(key)}"`,
          );
        }
        if (seen.has(key)) {
          throw new PaginationError(
            'INVALID_SPEC',
            `indexedShapes[${idx}] contains duplicate filter "${key}"`,
          );
        }
        seen.add(key);
        copy.push(key as TFilterKey);
      }
      return Object.freeze(copy);
    },
  );

  return Object.freeze({
    ...(name !== undefined ? { name } : {}),
    sortable: Object.freeze(normalizedSortable) as Readonly<TSortable>,
    defaultSort: Object.freeze({
      by: defaultBy as keyof TSortable & string,
      order: defaultOrder as SortOrder,
    }),
    limit: Object.freeze({
      default: defaultLimit,
      max: maxLimit,
    }),
    filters: Object.freeze(normalizedFilters),
    indexedShapes: Object.freeze(normalizedShapes),
    maxCursorLength,
  });
}

export function resolvePageRequest(
  spec: ListSpec<any, any>,
  request: PageRequest = {},
): ResolvedPageRequest {
  const req = request ?? {};

  const hasCursor = req.cursor !== undefined;
  const hasAnchor = req.anchor !== undefined;
  if (hasCursor && hasAnchor) {
    throw new PaginationError(
      'CURSOR_AND_ANCHOR',
      'cursor and anchor cannot be specified together',
    );
  }

  const sortKey = req.sort ?? spec.defaultSort.by;
  if (
    typeof sortKey !== 'string' ||
    !Object.prototype.hasOwnProperty.call(spec.sortable, sortKey)
  ) {
    throw new PaginationError(
      'INVALID_SORT',
      `Sort column "${String(sortKey)}" is not allowed`,
    );
  }

  const order = req.order ?? spec.defaultSort.order;
  if (!VALID_ORDERS.has(order)) {
    throw new PaginationError(
      'INVALID_SORT',
      `Sort order "${String(order)}" must be "asc" or "desc"`,
    );
  }

  const limit = req.limit ?? spec.limit.default;
  if (
    typeof limit !== 'number' ||
    !Number.isInteger(limit) ||
    limit < 1 ||
    limit > spec.limit.max
  ) {
    throw new PaginationError(
      'INVALID_LIMIT',
      `limit must be an integer between 1 and ${spec.limit.max}`,
    );
  }

  return {
    sortKey,
    column: spec.sortable[sortKey],
    order,
    limit,
    ...(hasCursor ? { cursor: req.cursor } : {}),
    ...(hasAnchor ? { anchor: req.anchor } : {}),
  };
}

import type { CursorDirection, SortFieldValue, SortOrder } from './types';

export type ComparisonOp = 'gt' | 'gte' | 'lt' | 'lte';

/**
 * Database-agnostic keyset seek predicate for (field, _id) sorted in the same direction.
 *
 * Represents:
 *   (field <fieldOp> value) OR (field == value AND _id <tieOp> id)
 */
export interface SeekPredicate {
  readonly field: string;
  readonly idField: '_id';
  readonly value: SortFieldValue;
  readonly id: string;
  readonly fieldOp: 'gt' | 'lt';
  readonly tieOp: ComparisonOp;
  readonly inclusive: boolean;
  readonly queryOrder: SortOrder;
  readonly reverseResults: boolean;
}

export function buildSeekPredicate(params: {
  field: string;
  value: SortFieldValue;
  id: string;
  order: SortOrder;
  direction: CursorDirection;
  inclusive?: boolean;
}): SeekPredicate {
  const { field, value, id, order, direction, inclusive = false } = params;
  const reverseResults = direction === 'before';
  const queryOrder: SortOrder = reverseResults
    ? order === 'asc'
      ? 'desc'
      : 'asc'
    : order;
  const fieldOp: 'gt' | 'lt' = queryOrder === 'asc' ? 'gt' : 'lt';
  const tieOp: ComparisonOp = inclusive
    ? queryOrder === 'asc'
      ? 'gte'
      : 'lte'
    : fieldOp;

  return {
    field,
    idField: '_id',
    value,
    id,
    fieldOp,
    tieOp,
    inclusive,
    queryOrder,
    reverseResults,
  };
}

/**
 * Reads a flat or dotted field path from a plain record.
 */
export function getFieldValue(
  record: Record<string, unknown>,
  fieldPath: string,
): unknown {
  if (!fieldPath.includes('.')) {
    return record[fieldPath];
  }
  const segments = fieldPath.split('.');
  let current: unknown = record;
  for (const segment of segments) {
    if (typeof current !== 'object' || current === null) return undefined;
    current = (current as Record<string, unknown>)[segment];
  }
  return current;
}

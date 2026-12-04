import { PaginationError } from './errors';
import { BASE64URL_RE, isPlainObject } from './internal';
import { ABSOLUTE_MAX_CURSOR_LENGTH } from './spec';
import type {
  CursorDirection,
  ListSpec,
  SortFieldType,
  SortFieldValue,
  SortOrder,
} from './types';

export const CURSOR_VERSION = 1 as const;

const REQUIRED_PAYLOAD_KEYS = ['v', 's', 'o', 'd', 'k', 'h'] as const;
const ALLOWED_PAYLOAD_KEYS = new Set(['v', 'l', 's', 'o', 'd', 'k', 'h']);

export type TypedCursorValue =
  | { readonly t: 'date'; readonly v: string }
  | { readonly t: 'number'; readonly v: number }
  | { readonly t: 'string'; readonly v: string };

export interface CursorPayload {
  readonly v: 1;
  readonly l?: string;
  readonly s: string;
  readonly o: SortOrder;
  readonly d: CursorDirection;
  readonly k: readonly [TypedCursorValue, string];
  readonly h: string;
}

export interface DecodedCursor {
  readonly version: 1;
  readonly list?: string;
  readonly sort: string;
  readonly order: SortOrder;
  readonly direction: CursorDirection;
  readonly value: SortFieldValue;
  readonly valueType: SortFieldType;
  readonly id: string;
  readonly filterHash: string;
}

function encodeTypedValue(
  type: SortFieldType,
  value: unknown,
): TypedCursorValue {
  if (type === 'date') {
    const isDate =
      value instanceof Date ||
      Object.prototype.toString.call(value) === '[object Date]';
    if (!isDate || Number.isNaN((value as Date).getTime())) {
      throw new Error('Cursor value for date sort column must be a valid Date');
    }
    return { t: 'date', v: (value as Date).toISOString() };
  }
  if (type === 'number') {
    if (typeof value !== 'number' || !Number.isFinite(value)) {
      throw new Error(
        'Cursor value for number sort column must be a finite number',
      );
    }
    return { t: 'number', v: Object.is(value, -0) ? 0 : value };
  }
  if (type === 'string') {
    if (typeof value !== 'string') {
      throw new Error('Cursor value for string sort column must be a string');
    }
    return { t: 'string', v: value };
  }
  throw new Error(`Unsupported sort column type "${String(type)}"`);
}

function decodeTypedValue(raw: unknown): {
  type: SortFieldType;
  value: SortFieldValue;
} {
  if (!isPlainObject(raw)) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor key value is malformed');
  }
  const keys = Object.keys(raw);
  if (keys.length !== 2 || !('t' in raw) || !('v' in raw)) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor key value is malformed');
  }
  if (raw.t === 'date') {
    if (typeof raw.v !== 'string') {
      throw new PaginationError('INVALID_CURSOR', 'Cursor date value is invalid');
    }
    const parsed = new Date(raw.v);
    if (Number.isNaN(parsed.getTime()) || parsed.toISOString() !== raw.v) {
      throw new PaginationError('INVALID_CURSOR', 'Cursor date value is invalid');
    }
    return { type: 'date', value: parsed };
  }
  if (raw.t === 'number') {
    if (typeof raw.v !== 'number' || !Number.isFinite(raw.v)) {
      throw new PaginationError(
        'INVALID_CURSOR',
        'Cursor number value is invalid',
      );
    }
    return { type: 'number', value: Object.is(raw.v, -0) ? 0 : raw.v };
  }
  if (raw.t === 'string') {
    if (typeof raw.v !== 'string') {
      throw new PaginationError(
        'INVALID_CURSOR',
        'Cursor string value is invalid',
      );
    }
    return { type: 'string', value: raw.v };
  }
  throw new PaginationError(
    'INVALID_CURSOR',
    `Unsupported cursor value type "${String(raw.t)}"`,
  );
}

/**
 * Encodes a server-side DB row boundary into an opaque base64url cursor.
 * Failures throw plain `Error` (never client-facing `PaginationError`) so
 * callers treat DB/encoding invariant violations as HTTP 500 internal errors.
 */
export function encodeCursor(input: {
  spec: ListSpec<any, any>;
  sort: string;
  order: SortOrder;
  direction: CursorDirection;
  value: SortFieldValue;
  id: string;
  filterHash: string;
}): string {
  const { spec, sort, order, direction, value, id, filterHash } = input;
  if (!Object.prototype.hasOwnProperty.call(spec.sortable, sort)) {
    throw new Error(`Sort column "${sort}" is not declared in spec`);
  }
  if (order !== 'asc' && order !== 'desc') {
    throw new Error(`Sort order "${String(order)}" is invalid`);
  }
  if (direction !== 'after' && direction !== 'before') {
    throw new Error(`Cursor direction "${String(direction)}" is invalid`);
  }
  if (typeof id !== 'string' || id.length === 0) {
    throw new Error('Cursor id must be a non-empty string');
  }
  if (typeof filterHash !== 'string' || filterHash.length === 0) {
    throw new Error('Cursor filterHash must be a non-empty string');
  }

  const column = spec.sortable[sort];
  const typedValue = encodeTypedValue(column.type, value);
  const payload: CursorPayload = {
    v: CURSOR_VERSION,
    ...(spec.name !== undefined ? { l: spec.name } : {}),
    s: sort,
    o: order,
    d: direction,
    k: [typedValue, id],
    h: filterHash,
  };

  const encoded = Buffer.from(JSON.stringify(payload), 'utf8').toString(
    'base64url',
  );
  const maxLength = spec.maxCursorLength ?? ABSOLUTE_MAX_CURSOR_LENGTH;
  if (encoded.length > maxLength) {
    throw new Error(
      `Encoded cursor length (${encoded.length}) exceeds spec maxCursorLength (${maxLength})`,
    );
  }
  return encoded;
}

export function parseCursor(
  cursor: string,
  maxLength: number = ABSOLUTE_MAX_CURSOR_LENGTH,
): DecodedCursor {
  if (
    typeof cursor !== 'string' ||
    cursor.length === 0 ||
    cursor.length > maxLength ||
    !BASE64URL_RE.test(cursor)
  ) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor format is invalid');
  }

  let buffer: Buffer;
  try {
    buffer = Buffer.from(cursor, 'base64url');
  } catch {
    throw new PaginationError('INVALID_CURSOR', 'Cursor encoding is invalid');
  }
  if (buffer.toString('base64url') !== cursor) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor encoding is invalid');
  }

  let raw: unknown;
  try {
    raw = JSON.parse(buffer.toString('utf8'));
  } catch {
    throw new PaginationError(
      'INVALID_CURSOR',
      'Cursor payload is not valid JSON',
    );
  }

  if (!isPlainObject(raw)) {
    throw new PaginationError(
      'INVALID_CURSOR',
      'Cursor payload must be an object',
    );
  }

  const keys = Object.keys(raw);
  if (
    !keys.every((key) => ALLOWED_PAYLOAD_KEYS.has(key)) ||
    !REQUIRED_PAYLOAD_KEYS.every((key) =>
      Object.prototype.hasOwnProperty.call(raw, key),
    )
  ) {
    throw new PaginationError(
      'INVALID_CURSOR',
      'Cursor payload has unexpected structure',
    );
  }

  if (raw.v !== CURSOR_VERSION) {
    throw new PaginationError(
      'INVALID_CURSOR',
      `Unsupported cursor version "${String(raw.v)}"`,
    );
  }
  if (
    raw.l !== undefined &&
    (typeof raw.l !== 'string' || raw.l.length === 0)
  ) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor list identity is invalid');
  }
  if (typeof raw.s !== 'string' || raw.s.length === 0) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor sort key is invalid');
  }
  if (raw.o !== 'asc' && raw.o !== 'desc') {
    throw new PaginationError('INVALID_CURSOR', 'Cursor order is invalid');
  }
  if (raw.d !== 'after' && raw.d !== 'before') {
    throw new PaginationError('INVALID_CURSOR', 'Cursor direction is invalid');
  }
  if (typeof raw.h !== 'string' || raw.h.length === 0) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor filter hash is invalid');
  }
  if (!Array.isArray(raw.k) || raw.k.length !== 2) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor key tuple is invalid');
  }

  const [rawTypedValue, rawId] = raw.k;
  const { type: valueType, value } = decodeTypedValue(rawTypedValue);
  if (typeof rawId !== 'string' || rawId.length === 0) {
    throw new PaginationError('INVALID_CURSOR', 'Cursor id is invalid');
  }

  return {
    version: CURSOR_VERSION,
    ...(raw.l !== undefined ? { list: raw.l } : {}),
    sort: raw.s,
    order: raw.o,
    direction: raw.d,
    value,
    valueType,
    id: rawId,
    filterHash: raw.h,
  };
}

export function decodeCursor(
  cursor: string,
  expected: {
    spec: ListSpec<any, any>;
    sort: string;
    order: SortOrder;
    filterHash: string;
  },
): DecodedCursor {
  const maxLength = expected.spec.maxCursorLength ?? ABSOLUTE_MAX_CURSOR_LENGTH;
  const decoded = parseCursor(cursor, maxLength);

  if (decoded.list !== expected.spec.name) {
    throw new PaginationError(
      'CURSOR_MISMATCH',
      'Cursor list identity does not match requested list',
    );
  }

  if (decoded.sort !== expected.sort) {
    throw new PaginationError(
      'CURSOR_MISMATCH',
      `Cursor sort "${decoded.sort}" does not match requested sort "${expected.sort}"`,
    );
  }
  if (decoded.order !== expected.order) {
    throw new PaginationError(
      'CURSOR_MISMATCH',
      `Cursor order "${decoded.order}" does not match requested order "${expected.order}"`,
    );
  }
  if (decoded.filterHash !== expected.filterHash) {
    throw new PaginationError(
      'CURSOR_MISMATCH',
      'Cursor filter hash does not match current filters',
    );
  }

  const column = expected.spec.sortable[expected.sort];
  if (!column) {
    throw new PaginationError(
      'INVALID_SORT',
      `Sort column "${expected.sort}" is not declared in spec`,
    );
  }
  if (decoded.valueType !== column.type) {
    throw new PaginationError(
      'INVALID_CURSOR',
      `Cursor value type "${decoded.valueType}" does not match column type "${column.type}"`,
    );
  }

  return decoded;
}

import { createHash } from 'node:crypto';

function canonicalize(value: unknown): string {
  if (value === null) return 'null';
  if (value === undefined) return 'undefined';

  switch (typeof value) {
    case 'boolean':
      return value ? 'b:true' : 'b:false';
    case 'number': {
      if (!Number.isFinite(value)) return `n:${String(value)}`;
      const normalized = Object.is(value, -0) ? 0 : value;
      return `n:${String(normalized)}`;
    }
    case 'bigint':
      return `bi:${value.toString()}`;
    case 'string':
      return `s:${JSON.stringify(value)}`;
    default:
      break;
  }

  if (value instanceof Date || Object.prototype.toString.call(value) === '[object Date]') {
    const time = (value as Date).getTime();
    return Number.isNaN(time) ? 'd:Invalid' : `d:${(value as Date).toISOString()}`;
  }

  if (value instanceof RegExp || Object.prototype.toString.call(value) === '[object RegExp]') {
    const regex = value as RegExp;
    const flags = regex.flags.split('').sort().join('');
    return `r:${JSON.stringify(regex.source)}/${flags}`;
  }

  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalize(item)).join(',')}]`;
  }

  if (typeof value === 'object') {
    const obj = value as Record<string, unknown>;
    // Handle BSON ObjectId-like values without traversing internal buffers
    if (
      obj._bsontype === 'ObjectId' &&
      typeof obj.toHexString === 'function'
    ) {
      return `oid:${(obj.toHexString as () => string)()}`;
    }
    const keys = Object.keys(obj)
      .filter((key) => obj[key] !== undefined)
      .sort();
    const entries = keys.map(
      (key) => `${JSON.stringify(key)}:${canonicalize(obj[key])}`,
    );
    return `{${entries.join(',')}}`;
  }

  return `other:${String(value)}`;
}

/**
 * Produces a stable, key-order-independent hash of user-supplied filters.
 * Undefined object properties are ignored so `{ a: 1, b: undefined }` matches `{ a: 1 }`.
 */
export function computeFilterHash(filter?: Record<string, unknown>): string {
  const canonical = canonicalize(filter ?? {});
  return createHash('sha256')
    .update(canonical, 'utf8')
    .digest('base64url')
    .slice(0, 22);
}

import { RESERVED_KEYS, UNSAFE_KEYS } from './contract';
import type { GatewayData, GatewayUser } from './contract';
import { invalidFields } from './errors';
import { unsafeFields } from './unsafe-fields';
const forbidden = new Set<string>([...RESERVED_KEYS, ...UNSAFE_KEYS]);
const plain = (value: unknown): value is Record<string, unknown> =>
  value !== null &&
  typeof value === 'object' &&
  (Object.getPrototypeOf(value) === Object.prototype ||
    Object.getPrototypeOf(value) === null);
export interface SpecNameIssue {
  field: string;
  reason: 'collision' | 'reserved' | 'unsafe';
}
export function findSpecNameIssues(spec: {
  path: string[];
  query: string[];
  body: string[];
}): SpecNameIssue[] {
  const seen = new Set<string>();
  const issues = new Map<string, SpecNameIssue>();
  for (const names of [spec.path, spec.query, spec.body]) {
    for (const name of new Set(names)) {
      if (seen.has(name))
        issues.set(`${name}:collision`, { field: name, reason: 'collision' });
      if (forbidden.has(name)) {
        const reason = (RESERVED_KEYS as readonly string[]).includes(name)
          ? 'reserved'
          : 'unsafe';
        issues.set(`${name}:${reason}`, { field: name, reason });
      }
      seen.add(name);
    }
  }
  return [...issues.values()].sort(
    (a, b) =>
      a.field.localeCompare(b.field) || a.reason.localeCompare(b.reason),
  );
}
/**
 * Gộp dữ liệu HTTP thành payload RPC và đặt metadata do gateway kiểm soát sau cùng.
 *
 * @remarks Đầu vào phải là kết quả HTTP/JSON parsing: params/query do router tạo
 * (string hoặc string[]), body do JSON body-parser tạo. Không kiểm tra khả năng
 * JSON-serialize; undefined được giữ nguyên để JSON transport xử lý.
 */
export function buildGatewayData(input: {
  params?: Record<string, unknown>;
  query?: Record<string, unknown>;
  body?: unknown;
  user?: GatewayUser;
  requestId: string;
  idempotencyKey?: string;
}): GatewayData {
  if (input.body !== undefined && !plain(input.body))
    throw invalidFields(['body']);
  const sources = [input.params ?? {}, input.query ?? {}, input.body ?? {}];
  const issues = findSpecNameIssues({
    path: Object.keys(sources[0]),
    query: Object.keys(sources[1]),
    body: Object.keys(sources[2]),
  });
  const fields = [
    ...issues.map((issue) => issue.field),
    ...unsafeFields(input.body),
  ];
  if (fields.length) throw invalidFields(fields);
  return {
    ...sources[0],
    ...sources[1],
    ...sources[2],
    ...(input.user === undefined
      ? {}
      : {
          user: {
            sub: input.user.sub,
            iss: input.user.iss,
            ...(input.user.permissions === undefined
              ? {}
              : { permissions: [...input.user.permissions] }),
          },
        }),
    requestId: input.requestId,
    ...(input.idempotencyKey === undefined
      ? {}
      : { idempotencyKey: input.idempotencyKey }),
  };
}

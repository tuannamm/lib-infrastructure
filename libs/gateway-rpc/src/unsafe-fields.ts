import { UNSAFE_KEYS } from './contract';
/** Quét dữ liệu JSON; không nhận đồ thị có vòng tham chiếu. */
export function unsafeFields(value: unknown, path = ''): string[] {
  if (!value || typeof value !== 'object') return [];
  return Object.keys(value).flatMap((key) => {
    const full = path ? `${path}.${key}` : key;
    return (UNSAFE_KEYS as readonly string[]).includes(key)
      ? [full]
      : unsafeFields((value as Record<string, unknown>)[key], full);
  });
}

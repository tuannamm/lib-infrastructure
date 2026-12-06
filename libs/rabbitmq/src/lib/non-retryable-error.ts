export class NonRetryableError extends Error {
  override readonly name = 'NonRetryableError';
  readonly nonRetryable = true as const;
  constructor(
    readonly reason: string,
    options?: { cause?: unknown },
  ) {
    super(reason, options);
  }
}

/** Recognises the marker in Nest RpcException payloads and wrapped causes. */
export function isNonRetryableError(error: unknown): boolean {
  const seen = new Set<object>();
  const pending = [error];
  while (pending.length) {
    const current = pending.pop();
    if (!current || typeof current !== 'object' || seen.has(current)) continue;
    seen.add(current);
    const wrapped = current as {
      nonRetryable?: unknown;
      cause?: unknown;
      getError?: () => unknown;
    };
    if (wrapped.nonRetryable === true) return true;
    pending.push(wrapped.cause);
    if (typeof wrapped.getError === 'function')
      pending.push(wrapped.getError());
  }
  return false;
}

export type PaginationErrorReason =
  | 'INVALID_CURSOR'
  | 'CURSOR_MISMATCH'
  | 'CURSOR_AND_ANCHOR'
  | 'INVALID_SORT'
  | 'INVALID_LIMIT'
  | 'INVALID_SPEC';

export class PaginationError extends Error {
  readonly code = 'VALIDATION_ERROR' as const;
  readonly reason: PaginationErrorReason;

  constructor(reason: PaginationErrorReason, message: string) {
    super(message);
    this.name = 'PaginationError';
    this.reason = reason;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

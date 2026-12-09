import { createHash } from 'node:crypto';

export type SafeErrorCategory =
  | 'unroutable'
  | 'broker_unavailable'
  | 'timeout'
  | 'channel_closed'
  | 'publish_nacked'
  | 'serialization'
  | 'unknown';

export const SAFE_ERROR_REASONS = {
  EVENT_OUTSIDE_TRANSACTION: 'EVENT_OUTSIDE_TRANSACTION',
  EVENT_VALIDATION_FAILED: 'EVENT_VALIDATION_FAILED',
  EVENT_NOT_REGISTERED: 'EVENT_NOT_REGISTERED',
  OUTBOX_LEASE_LOST: 'OUTBOX_LEASE_LOST',
  DATABASE_UNAVAILABLE: 'DATABASE_UNAVAILABLE',
  DATABASE_VALIDATION_FAILED: 'DATABASE_VALIDATION_FAILED',
  DATABASE_CONFLICT: 'DATABASE_CONFLICT',
  GATEWAY_INPUT_INVALID: 'GATEWAY_INPUT_INVALID',
  KEYCLOAK_ERROR: 'KEYCLOAK_ERROR',
  PAGINATION_ERROR: 'PAGINATION_ERROR',
  HEALTH_CONFIG_ERROR: 'HEALTH_CONFIG_ERROR',
  SERVICE_DISCOVERY_CONFIG_ERROR: 'SERVICE_DISCOVERY_CONFIG_ERROR',
} as const;

export type SafeErrorReason =
  (typeof SAFE_ERROR_REASONS)[keyof typeof SAFE_ERROR_REASONS];

export interface SafeErrorSummary {
  name: string;
  code: string | number;
  category: SafeErrorCategory;
  reason?: SafeErrorReason;
  fingerprint: string;
}

const OWN_ERROR_CLASS_TO_REASON: Readonly<Record<string, SafeErrorReason>> = {
  EventOutsideTransactionError: SAFE_ERROR_REASONS.EVENT_OUTSIDE_TRANSACTION,
  EventValidationError: SAFE_ERROR_REASONS.EVENT_VALIDATION_FAILED,
  EventNotRegisteredError: SAFE_ERROR_REASONS.EVENT_NOT_REGISTERED,
  OutboxLeaseLostError: SAFE_ERROR_REASONS.OUTBOX_LEASE_LOST,
  DatabaseError: SAFE_ERROR_REASONS.DATABASE_UNAVAILABLE,
  DatabaseValidationError: SAFE_ERROR_REASONS.DATABASE_VALIDATION_FAILED,
  DatabaseConflictError: SAFE_ERROR_REASONS.DATABASE_CONFLICT,
  GatewayInputError: SAFE_ERROR_REASONS.GATEWAY_INPUT_INVALID,
  KeycloakError: SAFE_ERROR_REASONS.KEYCLOAK_ERROR,
  PaginationError: SAFE_ERROR_REASONS.PAGINATION_ERROR,
  HealthConfigError: SAFE_ERROR_REASONS.HEALTH_CONFIG_ERROR,
  ServiceDiscoveryConfigError: SAFE_ERROR_REASONS.SERVICE_DISCOVERY_CONFIG_ERROR,
};

export const ALLOWED_ERROR_NAMES: ReadonlySet<string> = new Set([
  // Standard JavaScript / Node error classes
  'Error',
  'TypeError',
  'RangeError',
  'SyntaxError',
  'ReferenceError',
  'URIError',
  'AggregateError',
  'AbortError',
  'TimeoutError',
  'SystemError',
  // AMQP / RabbitMQ driver error classes
  'UnroutableCommandError',
  'IllegalOperationError',
  'AmqpError',
  'AMQPError',
  'ChannelClosedError',
  'ConnectionClosedError',
  // MongoDB / Mongoose driver error classes
  'MongoError',
  'MongoServerError',
  'MongoNetworkError',
  'MongoNetworkTimeoutError',
  'MongoServerSelectionError',
  'MongoWriteConcernError',
  'MongoBulkWriteError',
  'MongoDriverError',
  'MongoParseError',
  'MongoTopologyClosedError',
  'MongoRuntimeError',
  'MongoAPIError',
  'MongoTransactionError',
  'MongoExpiredSessionError',
  'MongoWaitQueueTimeoutError',
  'MongooseError',
  'ValidationError',
  'CastError',
  // Own workspace library error classes
  'CommandValidationError',
  'CommandOutsideTransactionError',
  ...Object.keys(OWN_ERROR_CLASS_TO_REASON),
]);

export const ALLOWED_ERROR_CODES: ReadonlySet<string> = new Set([
  // Node / POSIX network & I/O errno names
  'ECONNREFUSED',
  'ECONNRESET',
  'ECONNABORTED',
  'ETIMEDOUT',
  'ESOCKETTIMEDOUT',
  'EPIPE',
  'ENOTFOUND',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENETDOWN',
  'EHOSTDOWN',
  'EAI_AGAIN',
  'EAI_NONAME',
  'EAI_FAIL',
  'EADDRINUSE',
  'EADDRNOTAVAIL',
  'EACCES',
  'EPERM',
  'EBADF',
  'EMFILE',
  'ENFILE',
  'ENOMEM',
  'ENOSPC',
  'EIO',
  'EOF',
  // Node ERR_* & TLS codes
  'ERR_TIMEOUT',
  'ERR_SOCKET_CLOSED',
  'ERR_STREAM_DESTROYED',
  'ERR_STREAM_WRITE_AFTER_END',
  'ERR_CHANNEL_CLOSED',
  'ERR_IPC_CHANNEL_CLOSED',
  'ERR_INVALID_ARG_TYPE',
  'ERR_INVALID_ARG_VALUE',
  'ERR_TLS_CERT_ALTNAME_INVALID',
  'DEPTH_ZERO_SELF_SIGNED_CERT',
  'UNABLE_TO_VERIFY_LEAF_SIGNATURE',
  'CERT_HAS_EXPIRED',
  // AMQP / RabbitMQ symbolic codes
  'CHANNEL_CLOSED',
  'CONNECTION_CLOSED',
  'PUBLISH_NACKED',
  'NACK',
  'PRECONDITION_FAILED',
  'NOT_FOUND',
  'ACCESS_REFUSED',
  'RESOURCE_LOCKED',
  'CONNECTION_FORCED',
  'INTERNAL_ERROR',
  'NO_ROUTE',
  'UNROUTABLE',
  // MongoDB standard codeNames
  'DuplicateKey',
  'WriteConflict',
  'NotWritablePrimary',
  'PrimarySteppedDown',
  'ShutdownInProgress',
  'InterruptedAtShutdown',
  'InterruptedDueToReplStateChange',
  'NetworkTimeout',
  'MaxTimeMSExpired',
  'NoSuchTransaction',
  'TransientTransactionError',
  'UnknownTransactionCommitResult',
  // Own library codes
  'DEPENDENCY_UNAVAILABLE',
  'VALIDATION_ERROR',
  'DATABASE_CONFLICT',
  'EVENT_OUTSIDE_TRANSACTION',
  'EVENT_VALIDATION_FAILED',
  'EVENT_NOT_REGISTERED',
  'OUTBOX_LEASE_LOST',
]);

const BROKER_UNAVAILABLE_CODES = new Set<string | number>([
  'ECONNREFUSED',
  'ECONNRESET',
  'EPIPE',
  'ENOTFOUND',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENETDOWN',
  'EHOSTDOWN',
  'EAI_AGAIN',
  'ECONNABORTED',
  'DEPENDENCY_UNAVAILABLE',
  'INTERNAL_ERROR',
  503,
  504,
  541,
]);

const TIMEOUT_CODES = new Set<string | number>([
  'ETIMEDOUT',
  'ESOCKETTIMEDOUT',
  'ERR_TIMEOUT',
  'NetworkTimeout',
  'MaxTimeMSExpired',
]);

const CHANNEL_CLOSED_CODES = new Set<string | number>([
  'CHANNEL_CLOSED',
  'CONNECTION_CLOSED',
  'CONNECTION_FORCED',
  'ERR_CHANNEL_CLOSED',
  'ERR_SOCKET_CLOSED',
  'ERR_STREAM_DESTROYED',
  320,
  404,
  405,
  406,
]);

const PUBLISH_NACKED_CODES = new Set<string | number>([
  'PUBLISH_NACKED',
  'NACK',
  'NO_ROUTE',
  'UNROUTABLE',
  312,
]);

function unwrapError(value: unknown): unknown {
  const seen = new WeakSet<object>();
  let current = value;
  while (
    current &&
    typeof current === 'object' &&
    !(current instanceof Error) &&
    !seen.has(current)
  ) {
    seen.add(current);
    const rec = current as Record<string, unknown>;
    if (rec.err !== undefined) {
      current = rec.err;
      continue;
    }
    if (rec.error !== undefined) {
      current = rec.error;
      continue;
    }
    break;
  }
  return current;
}

function extractSafeName(error: unknown): string {
  if (error && typeof error === 'object') {
    const rec = error as { name?: unknown; constructor?: { name?: unknown } };
    if (typeof rec.name === 'string') {
      const trimmed = rec.name.trim();
      if (ALLOWED_ERROR_NAMES.has(trimmed)) {
        return trimmed;
      }
    }
    const ctorName = rec.constructor?.name;
    if (typeof ctorName === 'string' && ALLOWED_ERROR_NAMES.has(ctorName)) {
      return ctorName;
    }
  }
  return 'Error';
}

function extractSafeCodeFromRecord(
  record: Record<string, unknown>,
): string | number | undefined {
  for (const field of ['code', 'replyCode', 'statusCode', 'codeName', 'errno']) {
    const raw = record[field];
    if (typeof raw === 'number' && Number.isSafeInteger(raw)) {
      return raw;
    }
    if (typeof raw === 'string') {
      const trimmed = raw.trim();
      if (ALLOWED_ERROR_CODES.has(trimmed)) {
        return trimmed;
      }
    }
  }
  return undefined;
}

function extractSafeCode(error: unknown): string | number {
  if (!error || typeof error !== 'object') return 'UNKNOWN';
  const rec = error as Record<string, unknown>;
  const direct = extractSafeCodeFromRecord(rec);
  if (direct !== undefined) return direct;
  if (Array.isArray(rec.errors)) {
    for (const item of rec.errors) {
      if (item && typeof item === 'object') {
        const nested = extractSafeCodeFromRecord(item as Record<string, unknown>);
        if (nested !== undefined) return nested;
      }
    }
  }
  return 'UNKNOWN';
}

function extractInternalSignalText(error: unknown): string {
  if (error instanceof Error) return error.message || '';
  if (error && typeof error === 'object') {
    const msg = (error as Record<string, unknown>).message;
    if (typeof msg === 'string') return msg;
  }
  return typeof error === 'string' ? error : '';
}

function classifyErrorCategory(
  name: string,
  code: string | number,
  reason: SafeErrorReason | undefined,
  signalText: string,
): SafeErrorCategory {
  if (
    name === 'UnroutableCommandError' ||
    code === 'UNROUTABLE' ||
    code === 'NO_ROUTE' ||
    code === 312
  ) {
    return 'unroutable';
  }
  if (
    name === 'TimeoutError' ||
    name === 'MongoNetworkTimeoutError' ||
    name === 'MongoWaitQueueTimeoutError' ||
    TIMEOUT_CODES.has(code) ||
    /\btimed?\s*out\b/i.test(signalText)
  ) {
    return 'timeout';
  }
  if (
    name === 'ChannelClosedError' ||
    name === 'ConnectionClosedError' ||
    CHANNEL_CLOSED_CODES.has(code) ||
    /\bchannel\s+closed\b|\bconnection\s+closed\b|\bshutting\s+down\b/i.test(
      signalText,
    )
  ) {
    return 'channel_closed';
  }
  if (
    PUBLISH_NACKED_CODES.has(code) ||
    /\bnack(?:ed)?\b|\bno matching queue\b|\bunroutable\b|\bbasic\.return\b/i.test(
      signalText,
    )
  ) {
    return 'publish_nacked';
  }
  if (
    name === 'SyntaxError' ||
    name === 'TypeError' ||
    name === 'EventValidationError' ||
    name === 'DatabaseValidationError' ||
    name === 'ValidationError' ||
    reason === SAFE_ERROR_REASONS.EVENT_VALIDATION_FAILED ||
    reason === SAFE_ERROR_REASONS.DATABASE_VALIDATION_FAILED ||
    code === 'ERR_INVALID_ARG_TYPE' ||
    code === 'VALIDATION_ERROR' ||
    /\bjson\b|\bserializ|\bcircular\b|\binvalid\s+rabbitmq\s+event\b/i.test(
      signalText,
    )
  ) {
    return 'serialization';
  }
  if (
    BROKER_UNAVAILABLE_CODES.has(code) ||
    name === 'MongoNetworkError' ||
    name === 'MongoServerSelectionError' ||
    name === 'DatabaseError' ||
    reason === SAFE_ERROR_REASONS.DATABASE_UNAVAILABLE ||
    /\bbroker\s+unavailable\b|\bconnect\s+econn|\bsocket\s+hang\s+up\b|\bdisconnect/i.test(
      signalText,
    )
  ) {
    return 'broker_unavailable';
  }
  return 'unknown';
}

function computeFingerprint(
  name: string,
  code: string | number,
  category: SafeErrorCategory,
  reason?: SafeErrorReason,
): string {
  return createHash('sha256')
    .update(`${name}\0${String(code)}\0${category}\0${reason ?? ''}`)
    .digest('hex')
    .slice(0, 16);
}

/**
 * Shared allowlist error summarizer.
 * Emits ONLY strictly allowlisted fields: { name, code, category, reason?, fingerprint }.
 * Free-text messages, stack traces, and cause text are never included or hashed.
 */
export function toSafeErrorSummary(error: unknown): SafeErrorSummary {
  const target = unwrapError(error);
  const name = extractSafeName(target);
  const code = extractSafeCode(target);
  const reason = OWN_ERROR_CLASS_TO_REASON[name];
  const signalText = extractInternalSignalText(target);
  const category = classifyErrorCategory(name, code, reason, signalText);
  const fingerprint = computeFingerprint(name, code, category, reason);

  const summary: SafeErrorSummary = {
    name,
    code,
    category,
    fingerprint,
  };
  if (reason !== undefined) {
    summary.reason = reason;
  }
  return summary;
}

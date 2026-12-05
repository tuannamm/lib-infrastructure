import { Logger } from '@nestjs/common';
import {
  ALLOWED_ERROR_CODES,
  ALLOWED_ERROR_NAMES,
  SAFE_ERROR_REASONS,
  toSafeErrorSummary,
  type SafeErrorCategory,
  type SafeErrorReason,
} from '@lib-infrastructure/core';

const ALLOWED_REASONS: ReadonlySet<string> = new Set(
  Object.values(SAFE_ERROR_REASONS),
);

export type OutboxErrorCategory = SafeErrorCategory;

export interface OutboxLastError {
  name: string;
  code: string | number;
  category: OutboxErrorCategory;
  reason?: SafeErrorReason;
  attempt: number;
  at: string;
  fingerprint: string;
}

export interface FormatOutboxErrorOptions {
  attempt?: number;
  at?: Date;
}

export interface OutboxLogPayload {
  eventId?: string;
  source?: string;
  routingKey?: string;
  name?: string;
  code?: string | number;
  category?: OutboxErrorCategory;
  reason?: SafeErrorReason;
  attempt?: number;
  at?: string;
  fingerprint?: string;
}

/**
 * Converts any thrown error into an allowlisted structured diagnostic object
 * safe to persist in event_outbox.lastError and emit via structured logs.
 * Free-text messages, stack traces, and cause text are never persisted or logged.
 */
export function formatOutboxError(
  error: unknown,
  options: FormatOutboxErrorOptions = {},
): OutboxLastError {
  const summary = toSafeErrorSummary(error);
  const attempt =
    options.attempt !== undefined &&
    Number.isSafeInteger(options.attempt) &&
    options.attempt >= 1
      ? options.attempt
      : 1;
  const at = (options.at ?? new Date()).toISOString();

  const result: OutboxLastError = {
    name: summary.name,
    code: summary.code,
    category: summary.category,
    attempt,
    at,
    fingerprint: summary.fingerprint,
  };
  if (summary.reason !== undefined) {
    result.reason = summary.reason;
  }
  return result;
}

function isOutboxLogPayload(value: unknown): value is OutboxLogPayload {
  if (!value || typeof value !== 'object' || value instanceof Error) {
    return false;
  }
  const rec = value as Record<string, unknown>;
  return (
    typeof rec.category === 'string' ||
    typeof rec.eventId === 'string' ||
    typeof rec.source === 'string' ||
    typeof rec.routingKey === 'string'
  );
}

/**
 * Allowlist structured logger for event relay & publisher diagnostics.
 * Keeps eventId, source, and routingKey as explicit unmasked fields and never
 * logs free-text error messages, stack traces, or cause text.
 */
export class OutboxSafeLogger extends Logger {
  override log(label: string, payload?: OutboxLogPayload | unknown): void {
    super.log(this.serialize(label, payload));
  }

  override warn(label: string, payload?: OutboxLogPayload | unknown): void {
    super.warn(this.serialize(label, payload));
  }

  override error(label: string, payload?: OutboxLogPayload | unknown): void {
    super.error(this.serialize(label, payload));
  }

  override debug(label: string, payload?: OutboxLogPayload | unknown): void {
    super.debug(this.serialize(label, payload));
  }

  override verbose(label: string, payload?: OutboxLogPayload | unknown): void {
    super.verbose(this.serialize(label, payload));
  }

  private serialize(label: string, payload?: OutboxLogPayload | unknown): string {
    const out: Record<string, unknown> = { event: label };
    if (payload === undefined) {
      return JSON.stringify(out);
    }
    if (isOutboxLogPayload(payload)) {
      if (payload.eventId !== undefined) out.eventId = payload.eventId;
      if (payload.source !== undefined) out.source = payload.source;
      if (payload.routingKey !== undefined) out.routingKey = payload.routingKey;
      if (payload.name !== undefined) {
        out.name = ALLOWED_ERROR_NAMES.has(payload.name) ? payload.name : 'Error';
      }
      if (payload.code !== undefined) {
        out.code =
          (typeof payload.code === 'number' && Number.isSafeInteger(payload.code)) ||
          (typeof payload.code === 'string' && ALLOWED_ERROR_CODES.has(payload.code))
            ? payload.code
            : 'UNKNOWN';
      }
      if (payload.category !== undefined) out.category = payload.category;
      if (payload.reason !== undefined && ALLOWED_REASONS.has(payload.reason)) {
        out.reason = payload.reason;
      }
      if (payload.attempt !== undefined) out.attempt = payload.attempt;
      if (payload.at !== undefined) out.at = payload.at;
      if (payload.fingerprint !== undefined) out.fingerprint = payload.fingerprint;
      return JSON.stringify(out);
    }
    return JSON.stringify({ ...out, ...formatOutboxError(payload) });
  }
}

import { Logger } from '@nestjs/common';
import { toSafeErrorSummary, type SafeErrorSummary } from '@lib-infrastructure/core';

const ALLOWED_RABBITMQ_LOG_EVENTS: ReadonlySet<string> = new Set([
  'RabbitMQ publisher disconnected',
  'RabbitMQ publisher channel error',
  'Settlement failed; leaving message unacknowledged for redelivery',
  'Shutdown deadline reached',
  'Disconnected from RMQ. Trying to reconnect.',
  'RabbitMQ transport failure',
  'RabbitMQ transport error',
]);

/**
 * Formats RabbitMQ diagnostics as structured allowlist JSON via toSafeErrorSummary().
 * Never emits raw error messages, stack traces, multiline JSON, passwords, or cause text.
 */
export function formatRabbitMQLog(...args: unknown[]): string {
  let event: string | undefined;
  let summary: SafeErrorSummary | undefined;

  for (const arg of args) {
    if (arg === undefined || arg === null) continue;
    if (typeof arg === 'string') {
      if (ALLOWED_RABBITMQ_LOG_EVENTS.has(arg)) {
        event ??= arg;
      } else if (!summary) {
        summary = toSafeErrorSummary(arg);
      }
      continue;
    }
    if (!summary) {
      summary = toSafeErrorSummary(arg);
    }
  }

  const out: Record<string, unknown> = {
    event: event ?? 'RabbitMQ transport error',
  };
  if (summary) {
    out.name = summary.name;
    out.code = summary.code;
    out.category = summary.category;
    if (summary.reason !== undefined) {
      out.reason = summary.reason;
    }
    out.fingerprint = summary.fingerprint;
  }
  return JSON.stringify(out);
}

export class RabbitMQLogger extends Logger {
  override log(...args: unknown[]): void {
    super.log(formatRabbitMQLog(...args));
  }
  override warn(...args: unknown[]): void {
    super.warn(formatRabbitMQLog(...args));
  }
  override error(...args: unknown[]): void {
    super.error(formatRabbitMQLog(...args));
  }
  override debug(...args: unknown[]): void {
    super.debug(formatRabbitMQLog(...args));
  }
  override verbose(...args: unknown[]): void {
    super.verbose(formatRabbitMQLog(...args));
  }
}

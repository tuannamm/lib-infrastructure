import type { LoggerService } from '@nestjs/common';
import { context, trace, logs, SeverityNumber } from '@opentelemetry/api';
import { RequestContext } from '@lib-infrastructure/core';
import { inspect } from 'node:util';

const levels = { debug: 20, info: 30, warn: 40, error: 50, fatal: 60 } as const;
type Level = keyof typeof levels;
const secrets = /password|token|authorization|secret|cookie/i;
function clean(value: unknown, seen = new WeakSet<object>()): unknown {
  if (typeof value === 'string') return /(?:password|token|authorization|secret|cookie)[\s"']*[=:]/i.test(value) ? '[REDACTED]' : value;
  if (value instanceof Error) return clean(value.stack || value.message, seen);
  if (!value || typeof value !== 'object') return value;
  if (seen.has(value)) return '[Circular]';
  seen.add(value);
  if (Array.isArray(value)) return value.map(item => clean(item, seen));
  return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, secrets.test(key) ? '[REDACTED]' : clean(item, seen)]));
}
export class JsonLogger implements LoggerService {
  constructor(private readonly context?: string) {}
  log(message: unknown, ...args: unknown[]): void { this.write('info', message, args); }
  error(message: unknown, ...args: unknown[]): void { this.write('error', message, args); }
  warn(message: unknown, ...args: unknown[]): void { this.write('warn', message, args); }
  debug(message: unknown, ...args: unknown[]): void { this.write('debug', message, args); }
  verbose(message: unknown, ...args: unknown[]): void { this.write('debug', message, args); }
  fatal(message: unknown, ...args: unknown[]): void { this.write('fatal', message, args); }
  private write(level: Level, message: unknown, args: unknown[]): void {
    const configured = (process.env.LOG_LEVEL || 'info').toLowerCase() as Level;
    if (levels[level] < (levels[configured] ?? levels.info)) return;
    const strings = args.filter((arg): arg is string => typeof arg === 'string');
    const ctx = strings.length > (level === 'error' ? 1 : 0) ? strings[strings.length - 1] : this.context;
    const span = trace.getActiveSpan()?.spanContext();
    const extra = Object.assign({}, ...args.filter(arg => arg && typeof arg === 'object' && !(arg instanceof Error)).map(arg => clean(arg)));
    const err = level === 'error' ? args.find(arg => arg instanceof Error) || (strings.length ? strings[0] : undefined) || (message instanceof Error ? message : undefined) : undefined;
    const record = { ...extra, time: new Date().toISOString(), level, service: process.env.OTEL_SERVICE_NAME || process.env.SERVICE_NAME || '', context: clean(ctx || ''), msg: clean(message instanceof Error ? message.message : message), requestId: RequestContext.current()?.requestId || '', traceId: span?.traceId || '', spanId: span?.spanId || '', ...(err ? { err: clean(err) } : {}) };
    const json = JSON.stringify(record);
    process.stdout.write((process.env.LOG_FORMAT === 'pretty' ? inspect(record, { colors: false, breakLength: Infinity }) : json) + '\n');
    if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT?.trim()) logs.getLogger('project-management').emit({ severityNumber: { debug: SeverityNumber.DEBUG, info: SeverityNumber.INFO, warn: SeverityNumber.WARN, error: SeverityNumber.ERROR, fatal: SeverityNumber.FATAL }[level], severityText: level.toUpperCase(), body: json, context: context.active() });
  }
}

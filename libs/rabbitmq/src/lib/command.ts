import { EventPattern } from '@nestjs/microservices';
import { isValidEventActor, type EventActor } from '@lib-infrastructure/core';

/** Business command envelope; retry/delivery state belongs in AMQP headers. */
export interface RmqCommand<T = unknown> {
  id: string;
  pattern: string;
  version: number;
  source: string;
  target: string;
  occurredAt: string;
  correlationId: string;
  causationId?: string;
  actor: EventActor;
  data: T;
}

export const COMMAND_HEADER = 'x-rmq-command';
export const COMMAND_VERSION_HEADER = 'x-command-version';
export const COMMAND_EXTRA = '__rmqCommand';
export const COMMAND_DIRECT_EXTRA = '__rmqCommandDirect';
export const CONSUMED_COMMAND_EXTRA = '__rmqConsumedCommand';
export const COMMAND_PATTERN_DECORATOR_METADATA = Symbol.for(
  'lib:rmq:command-pattern',
);
export const COMMAND_PATTERN_REGEX = /^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*)+$/;

const UUID_REGEX =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const ISO_UTC_REGEX = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{3})?Z$/;

function hasControlChar(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) <= 0x1f) return true;
  }
  return false;
}

export function isValidCommandPattern(pattern: unknown): pattern is string {
  return (
    typeof pattern === 'string' &&
    COMMAND_PATTERN_REGEX.test(pattern) &&
    Buffer.byteLength(pattern) <= 255
  );
}

/** Validates a RabbitMQ command envelope and returns its pattern. */
export function commandPattern(value: unknown): string {
  if (!value || typeof value !== 'object' || Array.isArray(value)) {
    throw new Error('Invalid RabbitMQ command envelope');
  }
  const cmd = value as Record<string, unknown>;
  if (
    typeof cmd.id !== 'string' ||
    !UUID_REGEX.test(cmd.id) ||
    !isValidCommandPattern(cmd.pattern) ||
    typeof cmd.version !== 'number' ||
    !Number.isSafeInteger(cmd.version) ||
    cmd.version < 1 ||
    typeof cmd.source !== 'string' ||
    !cmd.source.trim() ||
    typeof cmd.target !== 'string' ||
    !cmd.target.trim() ||
    Buffer.byteLength(cmd.target) > 255 ||
    hasControlChar(cmd.target) ||
    typeof cmd.correlationId !== 'string' ||
    !cmd.correlationId.trim() ||
    (cmd.causationId !== undefined &&
      (typeof cmd.causationId !== 'string' ||
        !UUID_REGEX.test(cmd.causationId))) ||
    typeof cmd.occurredAt !== 'string' ||
    !ISO_UTC_REGEX.test(cmd.occurredAt) ||
    !Number.isFinite(Date.parse(cmd.occurredAt)) ||
    !isValidEventActor(cmd.actor) ||
    !Object.hasOwn(cmd, 'data') ||
    cmd.data === undefined
  ) {
    throw new Error('Invalid RabbitMQ command envelope');
  }
  const normalizedTime = new Date(cmd.occurredAt).toISOString();
  if (normalizedTime !== cmd.occurredAt.replace(/(?<=:\d{2})Z$/, '.000Z')) {
    throw new Error('Invalid RabbitMQ command timestamp');
  }
  return cmd.pattern;
}

export interface UnroutableCommandErrorDetails {
  queue: string;
  pattern?: string;
  commandId?: string;
  replyCode?: number;
  replyText?: string;
}

export class UnroutableCommandError extends Error {
  override readonly name = 'UnroutableCommandError';
  readonly code = 'UNROUTABLE' as const;
  readonly unroutable = true as const;
  readonly queue: string;
  readonly pattern?: string;
  readonly commandId?: string;
  readonly replyCode?: number;
  readonly replyText?: string;

  constructor(details: UnroutableCommandErrorDetails) {
    super('RabbitMQ command is unroutable: no matching queue');
    this.queue = details.queue;
    this.pattern = details.pattern;
    this.commandId = details.commandId;
    this.replyCode = details.replyCode;
    this.replyText = details.replyText;
  }
}

export function isUnroutableCommandError(
  error: unknown,
): error is UnroutableCommandError {
  if (error instanceof UnroutableCommandError) return true;
  if (!error || typeof error !== 'object') return false;
  const candidate = error as {
    unroutable?: unknown;
    name?: unknown;
  };
  return (
    candidate.unroutable === true ||
    candidate.name === 'UnroutableCommandError'
  );
}

/**
 * Low-level decorator registering a controller method as a RabbitMQ command
 * handler without creating any topic-exchange binding.
 */
export function CommandPattern(pattern: string): MethodDecorator {
  const eventPattern = EventPattern(pattern, {
    [COMMAND_EXTRA]: true,
    [COMMAND_DIRECT_EXTRA]: true,
  }) as MethodDecorator;
  return (target, propertyKey, descriptor) => {
    const result = eventPattern(target, propertyKey, descriptor);
    const fn =
      (result as PropertyDescriptor | undefined)?.value ?? descriptor?.value;
    if (fn && typeof fn === 'function') {
      const prev =
        (Reflect.getMetadata(COMMAND_PATTERN_DECORATOR_METADATA, fn) as
          | number
          | undefined) ?? 0;
      Reflect.defineMetadata(COMMAND_PATTERN_DECORATOR_METADATA, prev + 1, fn);
    }
    return result;
  };
}

export function getCommandPatternDecoratorCount(target: object): number {
  return (
    (Reflect.getMetadata(COMMAND_PATTERN_DECORATOR_METADATA, target) as
      | number
      | undefined) ?? 0
  );
}

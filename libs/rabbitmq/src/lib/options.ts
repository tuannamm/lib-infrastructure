import { retryQueueName } from './topology';
import type { InjectionToken, ModuleMetadata } from '@nestjs/common';

export interface RabbitMQOptions {
  uri?: string;
  queue?: string;
  exchange?: string;
  dlx?: string;
  dlq?: string;
  retryDelaysMs?: number[];
  prefetch?: number;
  startupTimeoutMs?: number;
  timeoutMs?: number;
  shutdownTimeoutMs?: number;
}

export interface RabbitMQAsyncOptions extends Pick<ModuleMetadata, 'imports'> {
  inject?: InjectionToken[];
  useFactory: (...args: any[]) => RabbitMQOptions | Promise<RabbitMQOptions>;
}

export type ResolvedRabbitMQOptions = Required<RabbitMQOptions>;
export const RABBITMQ_OPTIONS = Symbol('RABBITMQ_OPTIONS');

export function validateQueue(queue: string): string {
  if (
    typeof queue !== 'string' ||
    !queue.trim() ||
    queue.startsWith('amq.') ||
    Buffer.byteLength(`${queue}.dlq`) > 255 ||
    /[\x00-\x1f]/.test(queue)
  ) {
    throw new Error(
      'RABBITMQ_QUEUE must be a nonempty, non-reserved AMQP queue name',
    );
  }
  return queue;
}

export function positiveInteger(name: string, value: number): number {
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
  return value;
}

export function resolveRabbitMQOptions(
  options: RabbitMQOptions = {},
  env: NodeJS.ProcessEnv = process.env,
): ResolvedRabbitMQOptions {
  const uri = options.uri ?? env.RABBITMQ_URI;
  try {
    const parsed = new URL(uri ?? '');
    if (!['amqp:', 'amqps:'].includes(parsed.protocol) || !parsed.hostname)
      throw new Error();
  } catch {
    // Never include the URI: it can contain credentials.
    throw new Error('RABBITMQ_URI must be a valid amqp:// or amqps:// URI');
  }
  const queue = validateQueue(options.queue ?? env.RABBITMQ_QUEUE ?? '');
  const exchange = options.exchange ?? env.RABBITMQ_EXCHANGE ?? '';
  const dlx = options.dlx ?? env.RABBITMQ_DLX ?? `${queue}.dlx`;
  const dlq = options.dlq ?? env.RABBITMQ_DLQ ?? `${queue}.dlq`;
  for (const [name, value] of Object.entries({ exchange, dlx, dlq })) {
    if (name === 'exchange' && value === '') continue; // Legacy queue-only mode.
    if (
      typeof value !== 'string' ||
      !value.trim() ||
      value.startsWith('amq.') ||
      Buffer.byteLength(value) > 255 ||
      /[\x00-\x1f]/.test(value)
    ) {
      throw new Error(
        `RabbitMQ ${name} must be a nonempty, non-reserved AMQP name`,
      );
    }
  }
  if (queue === dlq || exchange === dlx) {
    throw new Error('RabbitMQ queue/DLQ and exchange/DLX must be distinct');
  }
  if (
    options.retryDelaysMs !== undefined &&
    !Array.isArray(options.retryDelaysMs)
  ) {
    throw new Error(
      'RABBITMQ_RETRY_DELAYS_MS option must be an array of positive integer milliseconds',
    );
  }
  const retryValue =
    options.retryDelaysMs ??
    env.RABBITMQ_RETRY_DELAYS_MS ??
    '5000,30000,120000';
  let retryDelaysMs: number[];
  if (Array.isArray(retryValue)) {
    retryDelaysMs = Array.from(retryValue);
  } else if (retryValue === 'none') {
    retryDelaysMs = [];
  } else if (
    typeof retryValue === 'string' &&
    /^\d+(,\d+)*$/.test(retryValue)
  ) {
    retryDelaysMs = retryValue.split(',').map(Number);
  } else {
    throw new Error(
      'RABBITMQ_RETRY_DELAYS_MS must be comma-separated positive integer milliseconds or none',
    );
  }
  if (
    retryDelaysMs.some((delay) => !Number.isSafeInteger(delay) || delay <= 0)
  ) {
    throw new Error(
      'RABBITMQ_RETRY_DELAYS_MS must contain positive safe integer milliseconds',
    );
  }
  if (
    exchange &&
    retryDelaysMs.some(
      (delay) => Buffer.byteLength(retryQueueName(queue, delay)) > 255,
    )
  ) {
    throw new Error('RabbitMQ retry queue name exceeds 255 bytes');
  }
  return {
    uri: uri!,
    queue,
    exchange,
    dlx,
    dlq,
    retryDelaysMs,
    prefetch: positiveInteger('prefetch', options.prefetch ?? 10),
    startupTimeoutMs: positiveInteger(
      'startupTimeoutMs',
      options.startupTimeoutMs ?? 10_000,
    ),
    timeoutMs: positiveInteger('timeoutMs', options.timeoutMs ?? 5_000),
    shutdownTimeoutMs: positiveInteger(
      'shutdownTimeoutMs',
      options.shutdownTimeoutMs ?? 10_000,
    ),
  };
}

export async function withDeadline<T>(
  work: Promise<T>,
  ms: number,
  label: string,
): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        timer = setTimeout(
          () => reject(new Error(`RabbitMQ ${label} timed out`)),
          ms,
        );
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

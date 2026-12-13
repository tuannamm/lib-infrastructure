import { currentTraceContext, traceCarrier } from '@lib-infrastructure/observability';
import {
  Inject,
  Injectable,
  type BeforeApplicationShutdown,
  type OnApplicationShutdown,
} from '@nestjs/common';
import { firstValueFrom, timeout } from 'rxjs';
import {
  RABBITMQ_OPTIONS,
  positiveInteger,
  validateQueue,
  type ResolvedRabbitMQOptions,
} from './options';
import { EventPublisher, UnroutableMessageError } from './event-publisher';
import {
  eventRoutingKey,
  EVENT_HEADER,
  EVENT_VERSION_HEADER,
  type RmqEvent,
} from './event';
import {
  commandPattern,
  COMMAND_HEADER,
  COMMAND_VERSION_HEADER,
  UnroutableCommandError,
  type RmqCommand,
} from './command';
import { RabbitMQClient } from './client';
import { RabbitMQServer } from './server';

export interface PublishEventOptions {
  traceContext?: Record<string, string>;
  exchange?: string;
  mandatory?: boolean;
}

export interface PublishCommandOptions {
  traceContext?: Record<string, string>;
  /** Destination queue name; defaults to `command.target`. */
  queue?: string;
}

@Injectable()
export class RabbitMQService
  implements BeforeApplicationShutdown, OnApplicationShutdown
{
  readonly server: RabbitMQServer;
  private readonly clients = new Map<string, RabbitMQClient>();
  private stopped = false;
  private readonly eventPublisher: EventPublisher;

  constructor(
    @Inject(RABBITMQ_OPTIONS) readonly options: ResolvedRabbitMQOptions,
  ) {
    this.eventPublisher = new EventPublisher(options);
    this.server = new RabbitMQServer(options, this.eventPublisher);
  }

  get isReady(): boolean {
    return !this.stopped && this.server.ready;
  }

  private client(queue: string): RabbitMQClient {
    if (this.stopped) throw new Error('RabbitMQ is shutting down');
    validateQueue(queue);
    let client = this.clients.get(queue);
    if (!client) {
      client = new RabbitMQClient(this.options, queue);
      this.clients.set(queue, client);
    }
    return client;
  }

  /** Low-level exchange publishing; existing direct emit/send remain unchanged. */
  async publishEvent(
    event: RmqEvent,
    options: PublishEventOptions = {},
  ): Promise<void> {
    if (this.stopped) throw new Error('RabbitMQ is shutting down');
    const exchange = options.exchange ?? this.options.exchange;
    if (!exchange)
      throw new Error('RABBITMQ_EXCHANGE is required to publish events');
    const pattern = eventRoutingKey(event);
    if (exchange !== this.options.exchange) {
      await this.eventPublisher.ensureTopicExchange(exchange);
    }
    const headers: Record<string, unknown> = { ...traceCarrier(options.traceContext ?? currentTraceContext()), [EVENT_HEADER]: 1 };
    if (event.version !== undefined) {
      headers[EVENT_VERSION_HEADER] = event.version;
    }
    await this.eventPublisher.publish(
      exchange,
      pattern,
      Buffer.from(JSON.stringify({ pattern, data: event })),
      {
        contentType: 'application/json',
        messageId: event.id,
        correlationId: event.correlationId,
        mandatory: options.mandatory ?? true,
        headers,
      },
    );
  }

  /**
   * Publishes a command to the default exchange `''` with `routingKey = queue`,
   * `persistent: true`, `mandatory: true`, and publisher confirms.
   * Throws `UnroutableCommandError` if the broker returns the message (even when confirmed).
   */
  async publishCommand(
    command: RmqCommand,
    options: PublishCommandOptions = {},
  ): Promise<void> {
    if (this.stopped) throw new Error('RabbitMQ is shutting down');
    const pattern = commandPattern(command);
    const queue = validateQueue(options.queue ?? command.target);
    const headers: Record<string, unknown> = {
      ...traceCarrier(options.traceContext ?? currentTraceContext()),
      [COMMAND_HEADER]: 1,
      [COMMAND_VERSION_HEADER]: command.version,
    };
    try {
      await this.eventPublisher.publish(
        '',
        queue,
        Buffer.from(JSON.stringify({ pattern, data: command })),
        {
          contentType: 'application/json',
          messageId: command.id,
          correlationId: command.correlationId,
          mandatory: true,
          headers,
        },
      );
    } catch (error) {
      if (error instanceof UnroutableMessageError) {
        throw new UnroutableCommandError({
          queue,
          pattern,
          commandId: command.id,
          replyCode: error.replyCode,
          replyText: error.replyText,
        });
      }
      throw error;
    }
  }

  async emit(queue: string, pattern: string, payload: unknown): Promise<void> {
    const client = this.client(queue);
    try {
      await firstValueFrom(
        client.emit(pattern, payload).pipe(timeout(this.options.timeoutMs)),
      );
    } catch (error) {
      // Closing removes buffered sends so timed-out messages cannot be published later.
      if (this.clients.get(queue) === client) this.clients.delete(queue);
      await client.close();
      throw error;
    }
  }

  async send<T>(
    queue: string,
    pattern: string,
    payload: unknown,
    options: { timeoutMs?: number } = {},
  ): Promise<T> {
    const timeoutMs = positiveInteger(
      'timeoutMs',
      options.timeoutMs ?? this.options.timeoutMs,
    );
    const client = this.client(queue);
    try {
      return await firstValueFrom(
        client.send<T>(pattern, payload).pipe(timeout(timeoutMs)),
      );
    } catch (error) {
      if (error instanceof Error && error.name === 'TimeoutError') {
        if (this.clients.get(queue) === client) this.clients.delete(queue);
        await client.close();
      }
      throw error;
    }
  }

  async beforeApplicationShutdown(): Promise<void> {
    await this.server.drain();
    this.stopped = true;
  }

  async onApplicationShutdown(): Promise<void> {
    this.stopped = true;
    await Promise.allSettled(
      [...this.clients.values()].map((client) => client.close()),
    );
    this.clients.clear();
    await this.server.close();
  }
}

import { randomUUID } from 'node:crypto';
import {
  connect,
  type AmqpConnectionManager,
  type ChannelWrapper,
} from 'amqp-connection-manager';
import type { ConfirmChannel, Message, Options } from 'amqplib';
import type { ResolvedRabbitMQOptions } from './options';
import { withDeadline } from './options';
import { RabbitMQLogger } from './safe-logger';

const TRANSFER_HEADER = 'x-rmq-transfer-id';

interface ReturnedMessageInfo {
  replyCode?: number;
  replyText?: string;
  exchange?: string;
  routingKey?: string;
}

export class UnroutableMessageError extends Error {
  override readonly name = 'UnroutableMessageError';
  readonly code = 'UNROUTABLE' as const;
  readonly exchange: string;
  readonly routingKey: string;
  readonly replyCode?: number;
  readonly replyText?: string;

  constructor(details: {
    exchange: string;
    routingKey: string;
    replyCode?: number;
    replyText?: string;
  }) {
    super('RabbitMQ message has no matching queue');
    this.exchange = details.exchange;
    this.routingKey = details.routingKey;
    this.replyCode = details.replyCode;
    this.replyText = details.replyText;
  }
}

function hasControlChar(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    if (value.charCodeAt(i) <= 0x1f) return true;
  }
  return false;
}

/** Confirmed, mandatory transport publishing, shared by event delivery and settlement. */
export class EventPublisher {
  private connection?: AmqpConnectionManager;
  private channel?: ChannelWrapper;
  private readonly returned = new Map<string, ReturnedMessageInfo>();
  private readonly pending = new Set<string>();
  private readonly assertedExchanges = new Set<string>();
  private readonly logger = new RabbitMQLogger('RabbitMQPublisher');

  constructor(private readonly config: ResolvedRabbitMQOptions) {}

  private getChannel(): ChannelWrapper {
    if (this.channel) return this.channel;
    const connection = connect([this.config.uri], {
      reconnectTimeInSeconds: 1,
      heartbeatIntervalInSeconds: 5,
      connectionOptions: { timeout: this.config.timeoutMs },
    });
    connection.on('disconnect', ({ err }) =>
      this.logger.warn('RabbitMQ publisher disconnected', err),
    );
    const channel = connection.createChannel({
      confirm: true,
      json: false,
      setup: async (raw: ConfirmChannel) => {
        raw.on('return', (message: Message) => {
          const token = message.properties.headers?.[TRANSFER_HEADER];
          if (typeof token === 'string' && this.pending.has(token)) {
            const fields = message.fields as Partial<ReturnedMessageInfo>;
            this.returned.set(token, {
              replyCode: fields?.replyCode,
              replyText: fields?.replyText,
              exchange: fields?.exchange,
              routingKey: fields?.routingKey,
            });
          }
        });
        if (this.config.exchange) {
          await raw.assertExchange(this.config.exchange, 'topic', {
            durable: true,
          });
        }
      },
    });
    channel.on('error', (error) =>
      this.logger.error('RabbitMQ publisher channel error', error),
    );
    this.connection = connection;
    this.channel = channel;
    return channel;
  }

  async ensureTopicExchange(exchange: string): Promise<void> {
    if (
      typeof exchange !== 'string' ||
      !exchange.trim() ||
      exchange.startsWith('amq.') ||
      Buffer.byteLength(exchange) > 255 ||
      hasControlChar(exchange)
    ) {
      throw new Error(
        'RabbitMQ exchange must be a nonempty, non-reserved AMQP name',
      );
    }
    if (
      exchange === this.config.exchange ||
      this.assertedExchanges.has(exchange)
    ) {
      return;
    }
    const channel = this.getChannel();
    this.assertedExchanges.add(exchange);
    try {
      await withDeadline(
        channel.addSetup(async (raw: ConfirmChannel) => {
          await raw.assertExchange(exchange, 'topic', { durable: true });
        }),
        this.config.timeoutMs,
        'assertExchange',
      );
    } catch (error) {
      this.assertedExchanges.delete(exchange);
      if (this.channel === channel) await this.close();
      throw error;
    }
  }

  async publish(
    exchange: string,
    routingKey: string,
    content: Buffer,
    options: Options.Publish = {},
  ): Promise<void> {
    const mandatory = options.mandatory ?? true;
    const channel = this.getChannel();
    const token = mandatory ? randomUUID() : undefined;
    if (token) this.pending.add(token);
    try {
      await withDeadline(
        channel.publish(exchange, routingKey, content, {
          ...options,
          persistent: true,
          mandatory,
          headers: token
            ? { ...options.headers, [TRANSFER_HEADER]: token }
            : options.headers,
        }),
        this.config.timeoutMs,
        'publish',
      );
      // basic.return precedes the confirm for an unroutable mandatory publish.
      const returned = token ? this.returned.get(token) : undefined;
      if (returned) {
        throw new UnroutableMessageError({
          exchange,
          routingKey,
          replyCode: returned.replyCode,
          replyText: returned.replyText,
        });
      }
    } catch (error) {
      // Unroutable mandatory returns are already settled on a healthy channel;
      // only close on transport/timeout failures to discard buffered publishes.
      if (
        !(error instanceof UnroutableMessageError) &&
        this.channel === channel
      ) {
        await this.close();
      }
      throw error;
    } finally {
      if (token) {
        this.pending.delete(token);
        this.returned.delete(token);
      }
    }
  }

  async close(): Promise<void> {
    const channel = this.channel;
    const connection = this.connection;
    this.channel = undefined;
    this.connection = undefined;
    this.assertedExchanges.clear();
    try {
      await channel?.close();
    } finally {
      await connection?.close();
    }
  }
}

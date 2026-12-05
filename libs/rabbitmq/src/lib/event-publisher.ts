import { randomUUID } from 'node:crypto';
import {
  connect,
  type AmqpConnectionManager,
  type ChannelWrapper,
} from 'amqp-connection-manager';
import type { ConfirmChannel, ConsumeMessage, Options } from 'amqplib';
import type { ResolvedRabbitMQOptions } from './options';
import { withDeadline } from './options';
import { RabbitMQLogger } from './safe-logger';

const TRANSFER_HEADER = 'x-rmq-transfer-id';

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
  private readonly returned = new Set<string>();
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
        raw.on('return', (message: ConsumeMessage) => {
          const token = message.properties.headers?.[TRANSFER_HEADER];
          if (typeof token === 'string' && this.pending.has(token))
            this.returned.add(token);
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
      if (token && this.returned.has(token))
        throw new Error('RabbitMQ message has no matching queue');
    } catch (error) {
      // Discard buffered publishes on timeout/failure, as with legacy clients.
      if (this.channel === channel) await this.close();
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

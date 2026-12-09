import type { Channel } from 'amqplib';

export interface DeadLetterTopology {
  dlx: string;
  dlq: string;
  exchange?: string;
  retryDelaysMs?: readonly number[];
  declareRetryQueues?: boolean;
}

export function retryQueueName(queue: string, delay: number): string {
  const label =
    delay % 60000 === 0
      ? `${delay / 60000}m`
      : delay % 1000 === 0
        ? `${delay / 1000}s`
        : `${delay}ms`;
  return `${queue}.retry.${label}`;
}

export function queueOptions(queue: string, dlx = `${queue}.dlx`) {
  return {
    durable: true,
    arguments: {
      'x-dead-letter-exchange': dlx,
      'x-dead-letter-routing-key': queue,
    },
  };
}

export async function declareTopology(
  channel: Channel,
  queue: string,
  topology: DeadLetterTopology = { dlx: `${queue}.dlx`, dlq: `${queue}.dlq` },
): Promise<void> {
  await channel.assertExchange(topology.dlx, 'direct', { durable: true });
  await channel.assertQueue(topology.dlq, { durable: true });
  await channel.bindQueue(topology.dlq, topology.dlx, queue);
  await channel.assertQueue(queue, queueOptions(queue, topology.dlx));
  if (topology.exchange || topology.declareRetryQueues) {
    for (const delay of topology.retryDelaysMs ?? []) {
      await channel.assertQueue(retryQueueName(queue, delay), {
        durable: true,
        arguments: {
          'x-queue-type': 'quorum',
          'x-message-ttl': delay,
          'x-dead-letter-exchange': '',
          'x-dead-letter-routing-key': queue,
          'x-dead-letter-strategy': 'at-least-once',
          'x-overflow': 'reject-publish',
        },
      });
    }
  }
}

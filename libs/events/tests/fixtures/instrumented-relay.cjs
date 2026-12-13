// Load the real SDK before amqplib or any library that imports it.
const { shutdownTelemetry } = require('@lib-infrastructure/observability/register');
const { context, trace, ROOT_CONTEXT } = require('@opentelemetry/api');
const { randomUUID } = require('node:crypto');
const mongoose = require('mongoose');
const { withSpan, currentTraceContext } = require('@lib-infrastructure/observability');
const { OutboxRelayService, OUTBOX_COLLECTION } = require('@lib-infrastructure/events');
const { resolveEventPublishOptions } = require('../../dist/lib/contracts.js');
const { RabbitMQService, resolveRabbitMQOptions, COMMAND_EXTRA } = require('@lib-infrastructure/rabbitmq');

(async () => {
  const source = `trace-${randomUUID().slice(0, 8)}`;
  const exchange = `${source}.events`;
  const queue = `${source}.consumer`;
  const config = resolveRabbitMQOptions({ uri: process.env.TEST_RABBITMQ_URI, queue, exchange, retryDelaysMs: [100] });
  const consumer = new RabbitMQService(config);
  const publisher = new RabbitMQService({ ...config, queue: `${source}.producer` });
  const connection = await mongoose.createConnection(process.env.TEST_MONGO_URI).asPromise();
  const seen = [];
  const attempts = new Map();
  let relay;
  let producerContext;
  for (const [pattern, extras] of [['task.created', undefined], ['task.create', { [COMMAND_EXTRA]: true }]]) {
    consumer.server.addHandler(pattern, async (_data, ctx) => {
      const attempt = (attempts.get(pattern) || 0) + 1;
      attempts.set(pattern, attempt);
      seen.push({ pattern, attempt, traceId: trace.getActiveSpan().spanContext().traceId, traceparent: ctx.getMessage().properties.headers.traceparent });
      if (attempt === 1) throw new Error('retry fixture');
    }, true, extras);
  }
  try {
    await new Promise((resolve, reject) => consumer.server.listen(error => error ? reject(error) : resolve()));
    const outbox = connection.db.collection(OUTBOX_COLLECTION);
    await withSpan('fixture.producer', async () => {
      producerContext = trace.getActiveSpan().spanContext();
      const now = new Date();
      const base = { version: 1, source, occurredAt: now.toISOString(), correlationId: randomUUID(), actor: { type: 'system', id: source }, data: {} };
      const rows = [
        { kind: 'event', destination: exchange, routingKey: 'task.created', envelope: { ...base, id: randomUUID(), type: 'task', action: 'created' } },
        { kind: 'command', destination: queue, routingKey: queue, envelope: { ...base, id: randomUUID(), pattern: 'task.create', target: queue } },
      ].map(row => ({ ...row, _id: row.envelope.id, seq: new mongoose.Types.ObjectId(), source, traceContext: currentTraceContext(), status: 'pending', attempts: 0, nextAttemptAt: now, lockedBy: null, lockedUntil: null, lastError: null, createdAt: now, publishedAt: null }));
      await outbox.insertMany(rows);
    });
    const ref = { get: token => token === RabbitMQService ? publisher : connection };
    relay = new OutboxRelayService(resolveEventPublishOptions({ exchange, relay: { intervalMs: 60000 } }), { source }, ref);
    const published = await context.with(ROOT_CONTEXT, () => relay.processBatch());
    if (published !== 2) throw new Error(`Expected 2 confirmed publications, received ${published}`);
    const deadline = Date.now() + 15000;
    while ([...attempts.values()].filter(count => count >= 2).length !== 2) {
      if (Date.now() > deadline) throw new Error('Consumer retry deadline');
      await new Promise(resolve => setTimeout(resolve, 20));
    }
    await consumer.beforeApplicationShutdown();
    process.stdout.write(JSON.stringify({ result: { producerContext, seen } }) + '\n');
  } finally {
    await relay?.onModuleDestroy();
    await consumer.onApplicationShutdown();
    await publisher.onApplicationShutdown();
    await connection.close();
    await shutdownTelemetry();
  }
})().catch(error => { process.stderr.write(error.stack + '\n'); process.exitCode = 1; });

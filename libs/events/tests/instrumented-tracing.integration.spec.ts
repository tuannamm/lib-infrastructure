import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { resolve } from 'node:path';
import { acquireTestInfra } from '@lib-infrastructure/jest-preset/test-infra';

test('real amqplib instrumentation preserves the producer trace through event/command relay and retries', async () => {
  const infra = await acquireTestInfra({ project: 'lib-events', suite: 'instrumented-trace', services: ['mongo', 'rabbitmq'] });
  const exports: any[] = [];
  const receiver = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk));
    request.on('end', () => {
      if (request.url === '/v1/traces') exports.push(JSON.parse(Buffer.concat(chunks).toString()));
      response.writeHead(200, { 'content-type': 'application/json' }); response.end('{}');
    });
  });
  await new Promise<void>(resolve => receiver.listen(0, '127.0.0.1', resolve));
  const child = spawn(process.execPath, [resolve(__dirname, 'fixtures/instrumented-relay.cjs')], {
    env: { ...process.env, TEST_MONGO_URI: infra.mongo!.uri, TEST_RABBITMQ_URI: infra.rabbitmq!.uri,
      OTEL_EXPORTER_OTLP_ENDPOINT: `http://127.0.0.1:${(receiver.address() as { port: number }).port}`,
      OTEL_EXPORTER_OTLP_PROTOCOL: 'http/json', OTEL_SERVICE_NAME: 'instrumented-relay-test',
      OTEL_BSP_SCHEDULE_DELAY: '60000', OTEL_METRIC_EXPORT_INTERVAL: '60000' },
  });
  let stdout = ''; let stderr = '';
  child.stdout.on('data', chunk => { stdout += chunk; });
  child.stderr.on('data', chunk => { stderr += chunk; });
  const deadline = setTimeout(() => child.kill('SIGKILL'), 45000);
  try {
    const code = await new Promise<number | null>((resolve, reject) => { child.on('error', reject); child.on('exit', resolve); });
    if (code !== 0) throw new Error(`Fixture exit ${code}: ${stderr}\n${stdout}`);
    const { producerContext, seen } = JSON.parse(stdout.split('\n').find(line => line.startsWith('{"result":'))!).result;
    expect(seen).toHaveLength(4);
    expect(new Set(seen.map((delivery: any) => delivery.traceId))).toEqual(new Set([producerContext.traceId]));
    for (const delivery of seen) expect(delivery.traceparent).toContain(producerContext.traceId);
    const spans = exports.flatMap(body => body.resourceSpans.flatMap((resource: any) => resource.scopeSpans.flatMap((scope: any) => scope.spans)));
    const publications = spans.filter(span => span.name.startsWith('publish '));
    expect(publications.length).toBeGreaterThanOrEqual(4);
    for (const span of publications) expect(span.traceId).toBe(producerContext.traceId);
    const relays = spans.filter(span => span.name === 'outbox.publish');
    expect(relays).toHaveLength(2);
    for (const span of relays) {
      expect(span.parentSpanId).toBe(producerContext.spanId);
      expect(span.links[0].spanId).toBe(producerContext.spanId);
    }
    expect(spans.filter(span => span.name === 'consume task.created' || span.name === 'consume task.create').length).toBeGreaterThanOrEqual(4);
  } finally {
    clearTimeout(deadline);
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await new Promise<void>(resolve => receiver.close(() => resolve()));
    await infra.cleanup();
  }
}, 120000);

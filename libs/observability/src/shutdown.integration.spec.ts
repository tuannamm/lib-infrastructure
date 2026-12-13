import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { resolve } from 'node:path';

test('SIGTERM closes Nest first and exports drain spans and JSON logs with native trace context', async () => {
  const bodies: { path: string; body: any }[] = [];
  const receiver = createServer((request, response) => {
    const chunks: Buffer[] = [];
    request.on('data', chunk => chunks.push(chunk));
    request.on('end', () => {
      bodies.push({ path: request.url!, body: JSON.parse(Buffer.concat(chunks).toString()) });
      response.writeHead(200, { 'content-type': 'application/json' }); response.end('{}');
    });
  });
  await new Promise<void>(resolve => receiver.listen(0, '127.0.0.1', resolve));
  const register = resolve(__dirname, '../dist/observability/src/register.js');
  const lib = resolve(__dirname, '../dist/observability/src/index.js');
  const script = `
    const { onShutdown, shutdownTelemetry } = require(${JSON.stringify(register)});
    const { withSpan, JsonLogger } = require(${JSON.stringify(lib)});
    const { Module } = require('@nestjs/common');
    const { NestFactory } = require('@nestjs/core');
    class App {}
    Module({ providers: [{ provide: 'drain', useValue: { async onApplicationShutdown() {
      await new Promise(resolve => setTimeout(resolve, 50));
      withSpan('during-shutdown', () => new JsonLogger('Drain').log('drained'));
    } } }] })(App);
    (async () => {
      const running = setInterval(() => {}, 1000);
      const app = await NestFactory.createApplicationContext(App, { logger: false });
      onShutdown(async () => { try { await app.close(); } finally { await shutdownTelemetry(); clearInterval(running); } });
      process.stdout.write('READY\\n');
    })().catch(() => { process.exitCode = 1; });
  `;
  const child = spawn(process.execPath, ['-e', script], { env: { ...process.env,
    OTEL_EXPORTER_OTLP_ENDPOINT: `http://127.0.0.1:${(receiver.address() as { port: number }).port}`,
    OTEL_EXPORTER_OTLP_PROTOCOL: 'http/json', OTEL_SERVICE_NAME: 'shutdown-test',
    OTEL_BSP_SCHEDULE_DELAY: '60000', OTEL_BLRP_SCHEDULE_DELAY: '60000', OTEL_METRIC_EXPORT_INTERVAL: '60000' },
  });
  let stdout = ''; let stderr = ''; let signalled = false;
  child.stdout.on('data', chunk => { stdout += chunk; if (!signalled && stdout.includes('READY\n')) { signalled = true; child.kill('SIGTERM'); setTimeout(() => child.kill('SIGINT'), 10); } });
  child.stderr.on('data', chunk => { stderr += chunk; });
  const deadline = setTimeout(() => child.kill('SIGKILL'), 15000);
  try {
    const code = await new Promise<number | null>((resolve, reject) => { child.on('error', reject); child.on('exit', resolve); });
    if (code !== 0) throw new Error(`Shutdown child exit ${code}: ${stderr}\n${stdout}`);
    const spans = bodies.filter(item => item.path === '/v1/traces').flatMap(item => item.body.resourceSpans.flatMap((resource: any) => resource.scopeSpans.flatMap((scope: any) => scope.spans)));
    const span = spans.find(span => span.name === 'during-shutdown');
    expect(span).toBeDefined();
    expect(spans.filter(span => span.name === 'during-shutdown')).toHaveLength(1);
    const records = bodies.filter(item => item.path === '/v1/logs').flatMap(item => item.body.resourceLogs.flatMap((resource: any) => resource.scopeLogs.flatMap((scope: any) => scope.logRecords)));
    const record = records.find(record => JSON.parse(record.body.stringValue).msg === 'drained');
    expect(record.traceId).toBe(span.traceId);
    expect(record.spanId).toBe(span.spanId);
    expect(record.attributes ?? []).not.toEqual(expect.arrayContaining([expect.objectContaining({ key: 'record' })]));
    expect(stdout).toContain(record.body.stringValue + '\n');
    expect(JSON.parse(record.body.stringValue)).toMatchObject({ traceId: span.traceId, spanId: span.spanId });
  } finally {
    clearTimeout(deadline);
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    await new Promise<void>(resolve => receiver.close(() => resolve()));
  }
}, 20000);

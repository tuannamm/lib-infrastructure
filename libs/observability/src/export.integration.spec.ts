import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { resolve } from 'node:path';

test('SDK exports a span, metric and log to an OTLP receiver', async () => {
  const paths: string[] = [];
  const server = createServer((request, response) => { paths.push(request.url || ''); request.resume(); request.on('end', () => { response.writeHead(200, { 'content-type': 'application/x-protobuf' }); response.end(); }); });
  await new Promise<void>(done => server.listen(0, '127.0.0.1', done));
  const port = (server.address() as { port: number }).port;
  const register = resolve(__dirname, '../dist/observability/src/register.js');
  const lib = resolve(__dirname, '../dist/observability/src/index.js');
  const script = `require(${JSON.stringify(register)}); const lib = require(${JSON.stringify(lib)}); lib.withSpan('integration', () => { lib.instruments().consumerMessages.add(1); new lib.JsonLogger().log('integration log'); }); setTimeout(() => {}, 1000);`;
  try {
    const child = spawn(process.execPath, ['-e', script], { env: { ...process.env, OTEL_EXPORTER_OTLP_ENDPOINT: `http://127.0.0.1:${port}`, OTEL_SERVICE_NAME: 'integration-test', OTEL_METRIC_EXPORT_INTERVAL: '100', OTEL_BSP_SCHEDULE_DELAY: '100', OTEL_BLRP_SCHEDULE_DELAY: '100' } });
    let stderr = ''; child.stderr.on('data', chunk => { stderr += chunk; });
    const result = await new Promise<{ code: number | null; signal: string | null }>((done, reject) => { child.on('error', reject); child.on('exit', (code, signal) => done({ code, signal })); });
    if (result.code) throw new Error(`child exit ${result.code}: ${stderr}`);
    expect({ result, stderr, paths }).toMatchObject({ result: { code: 0 }, paths: expect.arrayContaining(['/v1/traces', '/v1/metrics', '/v1/logs']) });
  } finally { await new Promise<void>(done => server.close(() => done())); }
}, 20000);

import { metrics, context, trace, ROOT_CONTEXT, TraceFlags } from '@opentelemetry/api';
import { of, NEVER, throwError } from 'rxjs';
import {
  ServiceRpcClient,
  ServiceRpcRemoteError,
} from './service-rpc.client';
const instance = (id = 'one', port = 4000) => ({
  id,
  service: 'worker',
  host: '127.0.0.1',
  port,
  patterns: ['list'],
});
function fixture(instances = [instance()], options = {}) {
  const fetcher = jest.fn(
    async () => new Response(JSON.stringify({ instances })),
  );
  const close = jest.fn();
  const send = jest.fn(() => of({ items: [] }));
  const createClient = jest.fn(() => ({ send, close }));
  const client = new ServiceRpcClient(
    { registryUrl: 'http://registry', ...options },
    { fetch: fetcher, createClient: createClient as never },
  );
  return { client, fetcher, createClient, send, close };
}
it('resolves by service and pattern, caches snapshot and sends pattern/data', async () => {
  const f = fixture();
  await expect(f.client.send('worker', 'list', { limit: 20 })).resolves.toEqual(
    { items: [] },
  );
  await f.client.send('worker', 'list', {});
  expect(f.fetcher).toHaveBeenCalledTimes(1);
  expect(f.send).toHaveBeenCalledWith('list', { limit: 20 });
  f.client.close();
  expect(f.close).toHaveBeenCalledTimes(1);
});
it('round-robins matching instances', async () => {
  const f = fixture([instance(), instance('two', 4001)]);
  await f.client.send('worker', 'list', {});
  await f.client.send('worker', 'list', {});
  expect(f.createClient.mock.calls.map((c) => c[0].port)).toEqual([4000, 4001]);
  f.client.close();
});
it('reports service/pattern not found without opening TCP', async () => {
  const f = fixture();
  await expect(f.client.send('other', 'list', {})).rejects.toMatchObject({
    code: 'SERVICE_NOT_FOUND',
  });
  await expect(f.client.send('worker', 'other', {})).rejects.toMatchObject({
    code: 'SERVICE_NOT_FOUND',
  });
  expect(f.createClient).not.toHaveBeenCalled();
});
it('bounds resolution time even when fetch does not honor cancellation', async () => {
  const client = new ServiceRpcClient(
    { registryUrl: 'http://registry', resolveTimeoutMs: 10 },
    { fetch: (() => new Promise(() => {})) as never },
  );
  await expect(client.send('worker', 'list', {})).rejects.toMatchObject({
    code: 'RESOLVE_TIMEOUT',
  });
  client.close();
});
it('bounds RPC time and unsubscribes', async () => {
  const f = fixture(undefined, { rpcTimeoutMs: 10 });
  f.send.mockReturnValue(NEVER as never);
  await expect(f.client.send('worker', 'list', {})).rejects.toMatchObject({
    code: 'RPC_TIMEOUT',
  });
  f.client.close();
});
it('sanitizes network errors', async () => {
  const f = fixture();
  f.fetcher.mockRejectedValue(new Error('secret'));
  await expect(f.client.send('worker', 'list', {})).rejects.toMatchObject({
    code: 'DISCOVERY_UNAVAILABLE',
    message: 'Service discovery unavailable',
  });
});
it('refreshes an expired snapshot and rejects after shutdown', async () => {
  const f = fixture(undefined, { snapshotTtlMs: 1 });
  await f.client.send('worker', 'list', {});
  await new Promise((r) => setTimeout(r, 5));
  await f.client.send('worker', 'list', {});
  expect(f.fetcher).toHaveBeenCalledTimes(2);
  f.client.close();
  await expect(f.client.send('worker', 'list', {})).rejects.toMatchObject({
    code: 'CLIENT_CLOSED',
  });
});
it('sanitizes failed RPC calls', async () => {
  const f = fixture();
  f.send.mockReturnValue(throwError(() => new Error('secret')) as never);
  await expect(f.client.send('worker', 'list', {})).rejects.toMatchObject({
    code: 'RPC_UNAVAILABLE',
  });
  f.client.close();
});
it('preserves structured 4xx remote errors while sanitizing 5xx errors', async () => {
  const f = fixture();
  f.send.mockReturnValueOnce(
    throwError(() => ({
      statusCode: 400,
      code: 'VALIDATION_ERROR',
      message: 'Invalid cursor',
      details: [{ field: 'cursor' }],
    })) as never,
  );
  await expect(f.client.send('worker', 'list', {})).rejects.toMatchObject({
    name: 'ServiceRpcRemoteError',
    code: 'REMOTE_ERROR',
    statusCode: 400,
    remoteCode: 'VALIDATION_ERROR',
    message: 'Invalid cursor',
    details: [{ field: 'cursor' }],
  });
  f.send.mockReturnValueOnce(
    throwError(() => ({
      statusCode: 500,
      code: 'INTERNAL_ERROR',
      message: 'db password leaked',
    })) as never,
  );
  await expect(f.client.send('worker', 'list', {})).rejects.toMatchObject({
    code: 'RPC_UNAVAILABLE',
    message: 'Service RPC unavailable',
  });
  expect(ServiceRpcRemoteError).toBeDefined();
  f.client.close();
});

it.each(['ok', 'error', 'timeout'])('injects W3C context and records %s labels', async outcome => {
  const record = jest.fn();
  const m = metrics.getMeter('test');
  jest.spyOn(m, 'createHistogram').mockReturnValue({ record } as never);
  jest.spyOn(metrics, 'getMeter').mockReturnValue(m);
  const parent = trace.setSpanContext(ROOT_CONTEXT, { traceId: '12345678901234567890123456789012', spanId: '1234567890123456', traceFlags: TraceFlags.SAMPLED });
  jest.spyOn(context, 'active').mockReturnValue(parent);
  const f = fixture(undefined, { rpcTimeoutMs: 5 });
  if (outcome === 'error') f.send.mockReturnValue(throwError(() => new Error('failed')));
  if (outcome === 'timeout') f.send.mockReturnValue(NEVER);
  try {
    const pending = f.client.send('worker', 'list', { limit: 20 });
    if (outcome === 'ok') await expect(pending).resolves.toEqual({ items: [] });
    else await expect(pending).rejects.toThrow();
    expect(f.send).toHaveBeenCalledWith('list', { limit: 20, __rpcTrace: { traceparent: '00-12345678901234567890123456789012-1234567890123456-01' } });
    expect(record).toHaveBeenCalledWith(expect.any(Number), { pattern: 'list', outcome });
  } finally { f.client.close(); }
});

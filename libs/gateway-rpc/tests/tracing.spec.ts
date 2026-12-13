import 'reflect-metadata';
import { metrics, trace, context } from '@opentelemetry/api';
import { TracerProvider, SimpleSpanProcessor, InMemorySpanExporter } from '@opentelemetry/sdk-trace';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { IsString } from 'class-validator';
import { lastValueFrom, of, throwError } from 'rxjs';
import type { ExecutionContext } from '@nestjs/common';
import { parseGatewayInput, GatewayRequestContextInterceptor } from '../src/worker';
import { findGatewayRpcIssues } from '../src/worker';
import { Controller } from '@nestjs/common';
import { MessagePattern, Payload } from '@nestjs/microservices';

const exporter = new InMemorySpanExporter();
const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
const carrier = { traceparent: '00-12345678901234567890123456789012-1234567890123456-01', tracestate: 'vendor=value' };
beforeAll(() => { trace.setGlobalTracerProvider(provider); context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable()); });
afterAll(async () => { await provider.shutdown(); trace.disable(); context.disable(); });
afterEach(() => { exporter.reset(); delete process.env.LOG_ACCESS; });
class Input { @IsString() name!: string; }
test('reserved trace metadata is stripped before DTO validation and forbidden as a DTO field', () => {
  expect(parseGatewayInput(Input, { name: 'valid', __rpcTrace: carrier })).toEqual({ name: 'valid' });
  class Invalid { @IsString() __rpcTrace!: string; }
  expect(() => parseGatewayInput(Invalid, {})).toThrow('reserved keys: __rpcTrace');
  @Controller() class InvalidController {
    @MessagePattern('invalid') handle(@Payload() data: Invalid) { return data; }
  }
  expect(findGatewayRpcIssues([InvalidController])[0]).toContain('reserved keys: __rpcTrace');
});
test.each(['ok', 'error', 'timeout'])('server extracts the parent and records %s duration', async outcome => {
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => { expect(trace.getActiveSpan()?.isRecording()).toBe(true); return true; });
  const record = jest.fn();
  const m = metrics.getMeter('test');
  jest.spyOn(m, 'createHistogram').mockReturnValue({ record } as never);
  jest.spyOn(metrics, 'getMeter').mockReturnValue(m);
  const ctx = { getType: () => 'rpc', switchToRpc: () => ({ getData: () => ({ __rpcTrace: carrier, requestId: 'req-server', privatePayload: 'do-not-log' }), getContext: () => ({ getPattern: () => 'fixture.echo' }) }) } as unknown as ExecutionContext;
  const stream = new GatewayRequestContextInterceptor().intercept(ctx, { handle: () => {
    expect(trace.getActiveSpan()?.spanContext().traceId).toBe('12345678901234567890123456789012');
    return outcome === 'ok' ? of('done') : throwError(() => Object.assign(new Error('failed'), { name: outcome === 'timeout' ? 'TimeoutError' : 'Error' }));
  } });
  if (outcome === 'ok') await expect(lastValueFrom(stream)).resolves.toBe('done');
  else await expect(lastValueFrom(stream)).rejects.toThrow('failed');
  expect(record).toHaveBeenCalledWith(expect.any(Number), { pattern: 'fixture.echo', outcome });
  const span = exporter.getFinishedSpans()[0];
  expect(span.parentSpanContext?.spanId).toBe('1234567890123456');
  expect(output).toHaveBeenCalledTimes(1);
  const line = JSON.parse(String(output.mock.calls[0][0]));
  expect(line).toMatchObject({ level: 'info', msg: 'rpc.server', pattern: 'fixture.echo', outcome,
    durationMs: expect.any(Number), traceId: span.spanContext().traceId, spanId: span.spanContext().spanId, requestId: 'req-server' });
  expect(line.durationMs).toBeGreaterThanOrEqual(0);
  expect(JSON.stringify(line)).not.toContain('do-not-log');
});

test('LOG_ACCESS=false suppresses RPC server access logs', async () => {
  process.env.LOG_ACCESS = 'false';
  const output = jest.spyOn(process.stdout, 'write').mockImplementation(() => true);
  const ctx = { getType: () => 'rpc', switchToRpc: () => ({ getData: () => ({ __rpcTrace: carrier }), getContext: () => ({ getPattern: () => 'fixture.echo' }) }) } as unknown as ExecutionContext;
  await lastValueFrom(new GatewayRequestContextInterceptor().intercept(ctx, { handle: () => of('done') }));
  expect(output).not.toHaveBeenCalled();
});

import { trace, context } from '@opentelemetry/api';
import { TracerProvider, SimpleSpanProcessor, InMemorySpanExporter } from '@opentelemetry/sdk-trace';
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks';
import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
import { IsInt } from 'class-validator';
import { Controller, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { MessagePattern, Payload, Transport } from '@nestjs/microservices';
import { createServer } from 'node:http';
import { createServer as socketServer } from 'node:net';
import { ServiceRpcClient } from '@org/service-discovery-client';
class Input { @IsInt() limit!: number; }
@Controller()
class EchoController {
  @MessagePattern('fixture.echo') echo(@Payload() data: Input) {
    return { received: data };
  }
}
@Module({ imports: [GatewayRpcModule.forRoot()], controllers: [EchoController] })
class FixtureModule {}
it('discovers a service through the registry snapshot HTTP protocol and sends Nest TCP pattern/data', async () => {
  const exporter = new InMemorySpanExporter();
  const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
  trace.setGlobalTracerProvider(provider);
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  const portProbe = socketServer();
  await new Promise<void>((r) => portProbe.listen(0, '127.0.0.1', r));
  const port = (portProbe.address() as { port: number }).port;
  await new Promise<void>((r) => portProbe.close(() => r()));
  const app = await NestFactory.createMicroservice(FixtureModule, {
    transport: Transport.TCP,
    options: { host: '127.0.0.1', port },
    logger: false,
  });
  const server = createServer((req, res) => {
    expect(req.url).toBe('/v1/snapshot');
    res.setHeader('content-type', 'application/json');
    res.end(
      JSON.stringify({
        version: 1,
        instances: [
          {
            id: 'fixture',
            service: 'fixture',
            host: '127.0.0.1',
            port,
            patterns: ['fixture.echo'],
          },
        ],
      }),
    );
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const client = new ServiceRpcClient({
    registryUrl: `http://127.0.0.1:${(server.address() as { port: number }).port}`,
  });
  try {
    await app.listen();
    expect(await trace.getTracer('test').startActiveSpan('producer', async span => {
      try { return await client.send('fixture', 'fixture.echo', { limit: 20 }); }
      finally { span.end(); }
    })).toEqual(
      { received: { limit: 20 } },
    );
    const spans = exporter.getFinishedSpans();
    const producer = spans.find(s => s.name === 'producer')!;
    const rpcClient = spans.find(s => s.name === 'rpc.client fixture.echo')!;
    const rpcServer = spans.find(s => s.name === 'rpc.server fixture.echo')!;
    expect(spans).toHaveLength(3);
    expect(rpcClient.parentSpanContext?.spanId).toBe(producer.spanContext().spanId);
    expect(rpcServer.parentSpanContext?.spanId).toBe(rpcClient.spanContext().spanId);
    expect(new Set(spans.map(s => s.spanContext().traceId)).size).toBe(1);
  } finally {
    client.close();
    await app.close();
    await new Promise<void>((r) => server.close(() => r()));
    await provider.shutdown(); trace.disable(); context.disable();
  }
}, 15000);

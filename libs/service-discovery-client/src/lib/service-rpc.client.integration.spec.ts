import { Controller, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { MessagePattern, Payload, Transport } from '@nestjs/microservices';
import { createServer } from 'node:http';
import { createServer as socketServer } from 'node:net';
import { ServiceRpcClient } from './service-rpc.client';
@Controller()
class EchoController {
  @MessagePattern('fixture.echo') echo(@Payload() data: unknown) {
    return { received: data };
  }
}
@Module({ controllers: [EchoController] })
class FixtureModule {}
it('discovers a service through the registry snapshot HTTP protocol and sends Nest TCP pattern/data', async () => {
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
    expect(await client.send('fixture', 'fixture.echo', { limit: 20 })).toEqual(
      { received: { limit: 20 } },
    );
  } finally {
    client.close();
    await app.close();
    await new Promise<void>((r) => server.close(() => r()));
  }
}, 15000);

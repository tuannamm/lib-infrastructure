let sdkShutdown: (() => Promise<void>) | undefined;
let shutdown: Promise<void> | undefined;

export function shutdownTelemetry(): Promise<void> {
  return shutdown ??= sdkShutdown?.() ?? Promise.resolve();
}

/** One owner for signals: Nest close drains handlers before telemetry shuts down. */
export function onShutdown(close: () => Promise<void>): void {
  let closing: Promise<void> | undefined;
  const stop = () => {
    if (closing) return;
    const keepAlive = setInterval(() => {}, 1000);
    closing = close().catch(() => {
      process.stderr.write('Application shutdown failed\n');
      process.exitCode = 1;
    }).finally(() => {
      clearInterval(keepAlive);
      process.removeListener('SIGTERM', stop);
      process.removeListener('SIGINT', stop);
    });
  };
  process.on('SIGTERM', stop);
  process.on('SIGINT', stop);
}

if (process.env.OTEL_EXPORTER_OTLP_ENDPOINT?.trim()) {
  const { NodeSDK } = require('@opentelemetry/sdk-node') as typeof import('@opentelemetry/sdk-node');
  const { getNodeAutoInstrumentations } = require('@opentelemetry/auto-instrumentations-node') as typeof import('@opentelemetry/auto-instrumentations-node');
  process.env.OTEL_EXPORTER_OTLP_PROTOCOL ||= 'http/protobuf';
  const sdk = new NodeSDK({
    serviceName: process.env.OTEL_SERVICE_NAME || process.env.SERVICE_NAME,
    instrumentations: [getNodeAutoInstrumentations({
      '@opentelemetry/instrumentation-http': { enabled: true },
      '@opentelemetry/instrumentation-express': { enabled: true },
      '@opentelemetry/instrumentation-mongodb': { enabled: true },
      '@opentelemetry/instrumentation-mongoose': { enabled: true },
      '@opentelemetry/instrumentation-redis': { enabled: true },
      '@opentelemetry/instrumentation-amqplib': { enabled: true },
    })],
  });
  sdk.start();
  sdkShutdown = () => sdk.shutdown();
}

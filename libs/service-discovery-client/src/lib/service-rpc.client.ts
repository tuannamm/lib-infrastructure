import {
  ClientProxyFactory,
  Transport,
  type ClientProxy,
} from '@nestjs/microservices';

export type ServiceRpcErrorCode =
  | 'SERVICE_NOT_FOUND'
  | 'RESOLVE_TIMEOUT'
  | 'RPC_TIMEOUT'
  | 'DISCOVERY_UNAVAILABLE'
  | 'RPC_UNAVAILABLE'
  | 'REMOTE_ERROR'
  | 'CLIENT_CLOSED';
export class ServiceRpcError extends Error {
  constructor(
    readonly code: ServiceRpcErrorCode,
    message: string,
  ) {
    super(message);
    this.name = 'ServiceRpcError';
  }
}
export class ServiceRpcRemoteError extends ServiceRpcError {
  constructor(
    readonly statusCode: number,
    readonly remoteCode: string,
    message: string,
    readonly details?: unknown,
  ) {
    super('REMOTE_ERROR', message);
    this.name = 'ServiceRpcRemoteError';
  }
}

function toRemoteClientError(error: unknown): ServiceRpcRemoteError | undefined {
  if (!error || typeof error !== 'object') return undefined;
  const candidate =
    'error' in error &&
    (error as { error?: unknown }).error &&
    typeof (error as { error?: unknown }).error === 'object'
      ? ((error as { error: Record<string, unknown> }).error)
      : (error as Record<string, unknown>);
  const { statusCode, code, message, details } = candidate;
  if (
    typeof statusCode === 'number' &&
    Number.isInteger(statusCode) &&
    statusCode >= 400 &&
    statusCode < 500 &&
    typeof code === 'string' &&
    code.trim().length > 0 &&
    code.length <= 100 &&
    typeof message === 'string' &&
    message.trim().length > 0 &&
    message.length <= 500
  ) {
    return new ServiceRpcRemoteError(statusCode, code, message, details);
  }
  return undefined;
}
export interface ServiceRpcOptions {
  registryUrl: string;
  resolveTimeoutMs?: number;
  rpcTimeoutMs?: number;
  snapshotTtlMs?: number;
}
interface Instance {
  id: string;
  service: string;
  host: string;
  port: number;
  patterns: string[];
}
type TcpClient = Pick<ClientProxy, 'send' | 'close'>;
export class ServiceRpcClient {
  private readonly fetcher: typeof fetch;
  private readonly createClient: (instance: Instance) => TcpClient;
  private snapshot: Instance[] = [];
  private expires = 0;
  private refreshing?: Promise<void>;
  private readonly clients = new Map<string, TcpClient>();
  private readonly positions = new Map<string, number>();
  private closed = false;
  private readonly resolveTimeout: number;
  private readonly rpcTimeout: number;
  private readonly ttl: number;
  constructor(
    private readonly options: ServiceRpcOptions,
    deps: {
      fetch?: typeof fetch;
      createClient?: (instance: Instance) => TcpClient;
    } = {},
  ) {
    const url = new URL(options.registryUrl);
    if (
      !['http:', 'https:'].includes(url.protocol) ||
      url.username ||
      url.password ||
      url.search ||
      url.hash
    )
      throw new Error('Invalid registry URL');
    this.resolveTimeout = options.resolveTimeoutMs ?? 2000;
    this.rpcTimeout = options.rpcTimeoutMs ?? 5000;
    this.ttl = options.snapshotTtlMs ?? 1000;
    for (const value of [this.resolveTimeout, this.rpcTimeout, this.ttl])
      if (!Number.isSafeInteger(value) || value < 1)
        throw new Error('Invalid RPC timeout/cache duration');
    this.fetcher = deps.fetch ?? fetch;
    this.createClient =
      deps.createClient ??
      ((instance) =>
        ClientProxyFactory.create({
          transport: Transport.TCP,
          options: { host: instance.host, port: instance.port },
        }));
  }
  private async refresh(): Promise<void> {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const snapshot = await Promise.race([
        (async () => {
          const response = await this.fetcher(
            `${this.options.registryUrl.replace(/\/+$/, '')}/v1/snapshot`,
            { signal: controller.signal },
          );
          if (!response.ok) throw new Error('Registry unavailable');
          const body = (await response.json()) as { instances?: unknown };
          if (!Array.isArray(body.instances))
            throw new Error('Invalid snapshot');
          return body.instances.filter(
            (v): v is Instance =>
              typeof v?.id === 'string' &&
              typeof v.service === 'string' &&
              typeof v.host === 'string' &&
              v.host.length > 0 &&
              Number.isInteger(v.port) &&
              v.port > 0 &&
              v.port <= 65535 &&
              Array.isArray(v.patterns) &&
              v.patterns.every((p: unknown) => typeof p === 'string'),
          );
        })(),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(
              new ServiceRpcError(
                'RESOLVE_TIMEOUT',
                'Service resolution timed out',
              ),
            );
            controller.abort();
          }, this.resolveTimeout);
        }),
      ]);
      if (!this.closed) {
        this.snapshot = snapshot;
        this.expires = Date.now() + this.ttl;
      }
    } catch (error) {
      if (error instanceof ServiceRpcError) throw error;
      throw new ServiceRpcError(
        'DISCOVERY_UNAVAILABLE',
        'Service discovery unavailable',
      );
    } finally {
      if (timer) clearTimeout(timer);
    }
  }
  async send<TRequest, TResponse = unknown>(
    service: string,
    pattern: string,
    data: TRequest,
  ): Promise<TResponse> {
    if (this.closed)
      throw new ServiceRpcError('CLIENT_CLOSED', 'RPC client is closed');
    if (Date.now() >= this.expires) {
      this.refreshing ??= this.refresh().finally(() => {
        this.refreshing = undefined;
      });
      await this.refreshing;
    }
    if (this.closed)
      throw new ServiceRpcError('CLIENT_CLOSED', 'RPC client is closed');
    const instances = this.snapshot.filter(
      (i) => i.service === service && i.patterns.includes(pattern),
    );
    if (!instances.length)
      throw new ServiceRpcError(
        'SERVICE_NOT_FOUND',
        'No service instance handles this pattern',
      );
    const key = JSON.stringify([service, pattern]);
    const position = this.positions.get(key) ?? 0;
    const instance = instances[position % instances.length];
    this.positions.set(key, (position + 1) % instances.length);
    const endpoint = JSON.stringify([instance.host, instance.port]);
    let client = this.clients.get(endpoint);
    if (!client) {
      client = this.createClient(instance);
      this.clients.set(endpoint, client);
    }
    return new Promise<TResponse>((resolve, reject) => {
      let subscription: { unsubscribe(): void } | undefined;
      let settled = false;
      const timer = setTimeout(() => {
        subscription?.unsubscribe();
        reject(new ServiceRpcError('RPC_TIMEOUT', 'Service RPC timed out'));
      }, this.rpcTimeout);
      try {
        subscription = client.send<TResponse>(pattern, data).subscribe({
          next: (value) => {
            settled = true;
            clearTimeout(timer);
            resolve(value);
            subscription?.unsubscribe();
          },
          error: (err) => {
            clearTimeout(timer);
            reject(
              toRemoteClientError(err) ??
                new ServiceRpcError(
                  'RPC_UNAVAILABLE',
                  'Service RPC unavailable',
                ),
            );
          },
          complete: () => {
            clearTimeout(timer);
            reject(
              new ServiceRpcError(
                'RPC_UNAVAILABLE',
                'Service returned no response',
              ),
            );
          },
        });
        if (settled) subscription.unsubscribe();
      } catch {
        clearTimeout(timer);
        reject(
          new ServiceRpcError('RPC_UNAVAILABLE', 'Service RPC unavailable'),
        );
      }
    });
  }
  close(): void {
    this.closed = true;
    for (const client of this.clients.values()) client.close();
    this.clients.clear();
    this.snapshot = [];
  }
  onModuleDestroy(): void {
    this.close();
  }
}

import {
  Injectable,
  Module,
  type DynamicModule,
  type OnModuleInit,
} from '@nestjs/common';
import {
  DiscoveryModule,
  DiscoveryService,
  MetadataScanner,
  ModuleRef,
} from '@nestjs/core';
import {
  getDatabaseConnectionToken,
  getUnitOfWorkToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import {
  getConsumedEventMetadata,
  validateConsumedEventMetadata,
} from './consumed-event-metadata';
import {
  EVENT_CONSUME_OPTIONS,
  resolveEventConsumeOptions,
  type EventConsumeModuleOptions,
} from './contracts';
import { EventConsumeRuntime } from './event-consume.interceptor';

function getPrototype(target: unknown): object | null {
  if (!target) return null;
  if (typeof target === 'function') {
    return (target.prototype as object | undefined) ?? null;
  }
  if (typeof target === 'object') {
    return Object.getPrototypeOf(target) as object | null;
  }
  return null;
}

function getTargetName(target: unknown): string {
  if (typeof target === 'function') {
    return target.name || 'AnonymousController';
  }
  if (target && typeof target === 'object') {
    return target.constructor?.name || 'AnonymousController';
  }
  return 'AnonymousController';
}

function resolveMethodDescriptor(
  prototype: object,
  methodName: string,
): PropertyDescriptor | undefined {
  let current: object | null = prototype;
  while (current && current !== Object.prototype) {
    const descriptor = Reflect.getOwnPropertyDescriptor(current, methodName);
    if (descriptor) return descriptor;
    current = Object.getPrototypeOf(current) as object | null;
  }
  return undefined;
}

function validateDiscoveredConsumedEvents(
  discovery: DiscoveryService,
): string[] {
  const issues: string[] = [];
  const scanner = new MetadataScanner();
  const seenPrototypes = new Set<object>();

  const wrappers = [
    ...discovery.getControllers(),
    ...discovery.getProviders(),
  ];

  for (const wrapper of wrappers) {
    const target = wrapper.metatype ?? wrapper.instance;
    const prototype = getPrototype(target);
    if (!prototype || seenPrototypes.has(prototype)) continue;
    seenPrototypes.add(prototype);

    const className = getTargetName(target);
    for (const methodName of scanner.getAllMethodNames(prototype)) {
      const descriptor = resolveMethodDescriptor(prototype, methodName);
      const handler = descriptor?.value;
      if (!handler || typeof handler !== 'function') continue;

      const meta = getConsumedEventMetadata(handler);
      if (!meta) continue;

      issues.push(
        ...validateConsumedEventMetadata(`${className}.${methodName}`, meta),
      );
    }
  }

  return issues;
}

@Injectable()
class EventConsumeBootstrap implements OnModuleInit {
  constructor(private readonly runtime: EventConsumeRuntime) {}

  async onModuleInit(): Promise<void> {
    await this.runtime.assertReady();
  }
}

/**
 * Transactional inbox event consumption module for NestJS microservice `@ConsumedEvent` handlers.
 *
 * Requires `DatabaseModule` (`UnitOfWork` + MongoDB replica-set connection) and
 * a non-blank `SERVICE_NAME` environment variable. Creates the `event_inbox`
 * TTL index on `processedAt` (default 30 days) at boot and validates all
 * `@ConsumedEvent` handler declarations before listeners start.
 *
 * **Important:** External side effects outside MongoDB (HTTP calls, emails,
 * third-party APIs) are NOT protected by the MongoDB inbox transaction.
 */
@Module({})
export class EventConsumeModule {
  static forRoot(options: EventConsumeModuleOptions = {}): DynamicModule {
    const resolved = resolveEventConsumeOptions(options);
    const connectionToken = getDatabaseConnectionToken(resolved.connectionName);
    const uowToken = getUnitOfWorkToken(resolved.connectionName);

    return {
      module: EventConsumeModule,
      global: true,
      imports: [DiscoveryModule],
      providers: [
        { provide: EVENT_CONSUME_OPTIONS, useValue: resolved },
        {
          provide: EventConsumeRuntime,
          inject: [
            DiscoveryService,
            ModuleRef,
            { token: connectionToken, optional: true },
          ],
          useFactory: async (
            discovery: DiscoveryService,
            moduleRef: ModuleRef,
            connection?: DatabaseConnection,
          ) => {
            try {
              const serviceName = process.env.SERVICE_NAME?.trim() ?? '';
              if (!serviceName) {
                throw new Error(
                  'SERVICE_NAME environment variable is required to boot EventConsumeModule',
                );
              }

              const providerTokens = new Set<unknown>(
                discovery.getProviders().map((wrapper) => wrapper.token),
              );
              if (!providerTokens.has(connectionToken)) {
                const label = resolved.connectionName
                  ? ` "${resolved.connectionName}"`
                  : '';
                throw new Error(
                  `Database connection${label} is not registered. Import DatabaseModule alongside EventConsumeModule.`,
                );
              }
              if (!providerTokens.has(uowToken)) {
                const label = resolved.connectionName
                  ? ` "${resolved.connectionName}"`
                  : '';
                throw new Error(
                  `UnitOfWork${label} is not registered. Import DatabaseModule alongside EventConsumeModule.`,
                );
              }

              const issues = validateDiscoveredConsumedEvents(discovery);
              if (issues.length > 0) {
                throw new Error(
                  `Invalid EventConsumeModule configuration:\n- ${issues.join('\n- ')}`,
                );
              }

              const runtime = new EventConsumeRuntime(
                serviceName,
                resolved,
                moduleRef,
              );
              await runtime.ensureIndexes(connection);
              return runtime;
            } catch (error) {
              // Nest does not invoke shutdown hooks when DI instantiation aborts;
              // close this aborted module's database connection before rethrowing.
              if (connection && typeof connection.close === 'function') {
                await connection.close().catch(() => undefined);
              }
              throw error;
            }
          },
        },
        EventConsumeBootstrap,
      ],
      exports: [EventConsumeRuntime],
    };
  }
}

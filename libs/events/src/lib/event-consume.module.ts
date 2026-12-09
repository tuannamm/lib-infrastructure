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
  ANY_EVENT_PATTERN,
  getAnyEventDecoratorCount,
} from '@lib-infrastructure/rabbitmq';
import {
  getConsumedAnyEventCount,
  getConsumedEventMetadata,
  hasConsumedAnyEventConflict,
  validateConsumedEventMetadata,
} from './consumed-event-metadata';
import {
  EVENT_CONSUME_OPTIONS,
  resolveEventConsumeOptions,
  type EventConsumeModuleOptions,
} from './contracts';
import { getConsumedCommandMetadata } from './consumed-command';
import { validateCommandMetadata } from './outgoing-command';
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

const PATTERN_METADATA = 'microservices:pattern';
const PATTERN_HANDLER_METADATA = 'microservices:handler_type';
// Mirrors PatternHandler.EVENT in @nestjs/microservices/enums/pattern-handler.enum.
const PATTERN_HANDLER_EVENT = 2;

function validateDiscoveredConsumedEvents(
  discovery: DiscoveryService,
): string[] {
  const issues: string[] = [];
  const scanner = new MetadataScanner();
  const seenPrototypes = new Set<object>();
  const consumedAnyHandlers: string[] = [];
  const rawAnyHandlers: string[] = [];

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

      const handlerLabel = `${className}.${methodName}`;
      const command = getConsumedCommandMetadata(handler);
      const meta = getConsumedEventMetadata(handler);
      if (command) {
        issues.push(...validateCommandMetadata(command).map(issue => issue + ' on ' + handlerLabel));
        if (meta || getConsumedAnyEventCount(handler) || getAnyEventDecoratorCount(handler)) issues.push('ConsumedCommand cannot be combined with event decorators on ' + handlerLabel);
      }
      const consumedAnyCount = getConsumedAnyEventCount(handler);
      const rawAnyCount = getAnyEventDecoratorCount(handler);

      if (meta) {
        issues.push(...validateConsumedEventMetadata(handlerLabel, meta));
      }

      if (consumedAnyCount > 0) {
        consumedAnyHandlers.push(handlerLabel);
        if (consumedAnyCount > 1) {
          issues.push(
            `Duplicate @ConsumedAnyEvent() decorator on ${handlerLabel}`,
          );
        }
        if (meta) {
          issues.push(
            `@ConsumedAnyEvent() cannot be combined with @ConsumedEvent() on ${handlerLabel}`,
          );
        }
        if (rawAnyCount > 0) {
          issues.push(
            `@ConsumedAnyEvent() cannot be combined with @AnyEvent() on ${handlerLabel}`,
          );
        }
        const patterns = Reflect.getMetadata(PATTERN_METADATA, handler) as
          | unknown[]
          | undefined;
        const handlerType = Reflect.getMetadata(
          PATTERN_HANDLER_METADATA,
          handler,
        ) as number | undefined;
        if (
          hasConsumedAnyEventConflict(handler) ||
          handlerType !== PATTERN_HANDLER_EVENT ||
          !Array.isArray(patterns) ||
          patterns.length !== 1 ||
          patterns[0] !== ANY_EVENT_PATTERN
        ) {
          issues.push(
            `@ConsumedAnyEvent() cannot be combined with @EventPattern() or @MessagePattern() on ${handlerLabel}`,
          );
        }
      } else if (rawAnyCount > 0) {
        rawAnyHandlers.push(handlerLabel);
      }
    }
  }

  if (consumedAnyHandlers.length > 1) {
    issues.push(
      `Duplicate @ConsumedAnyEvent() handler (${consumedAnyHandlers.join(', ')}): at most one catch-all event handler is allowed per service`,
    );
  }
  if (consumedAnyHandlers.length > 0 && rawAnyHandlers.length > 0) {
    issues.push(
      `@ConsumedAnyEvent() (${consumedAnyHandlers.join(', ')}) cannot be used together with @AnyEvent() (${rawAnyHandlers.join(', ')}) in the same service`,
    );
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

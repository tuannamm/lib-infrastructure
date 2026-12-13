import {
  Injectable,
  Module,
  type ArgumentMetadata,
  type CallHandler,
  type DynamicModule,
  type ExecutionContext,
  type NestInterceptor,
  type PipeTransform,
} from '@nestjs/common';
import {
  INTERCEPTORS_METADATA,
  METHOD_METADATA,
  PATH_METADATA,
  PIPES_METADATA,
  SSE_METADATA,
} from '@nestjs/common/constants';
import {
  DiscoveryModule,
  DiscoveryService,
  MetadataScanner,
} from '@nestjs/core';
import {
  PATTERN_HANDLER_METADATA,
  PATTERN_METADATA,
} from '@nestjs/microservices/constants';
import { PatternHandler } from '@nestjs/microservices/enums/pattern-handler.enum';
import { RequestContext, type EventActor } from '@lib-infrastructure/core';
import { Observable } from 'rxjs';
import { JsonLogger, instruments, RPC_TRACE_FIELD, rpcOutcome, transportObservable } from '@lib-infrastructure/observability';
import { RESERVED_KEYS } from './contract';
import { invalidFields } from './errors';
import { assertDtoKeys, parseGatewayInput } from './parse';
import { isConcreteDtoClass, readPayloadParams } from './payload-metadata';

/**
 * Method-scoped RPC-only pipe attached by `GatewayRpcModule.forRoot()` to
 * validated `@MessagePattern` handlers that declare a `@Payload()` DTO.
 * Fails closed if invoked on a `body`/`@Payload()` parameter with property
 * extraction or a non-concrete DTO metatype.
 */
@Injectable()
export class GatewayPayloadPipe implements PipeTransform {
  transform(value: unknown, metadata: ArgumentMetadata): unknown {
    if (metadata.type !== 'body') return value;
    if (metadata.data !== undefined) {
      throw new Error(
        `@Payload('${String(metadata.data)}') property extraction is not allowed; use @Payload() with a concrete DTO class`,
      );
    }
    if (!isConcreteDtoClass(metadata.metatype)) {
      throw new Error(
        `@Payload() parameter must be typed as a concrete DTO class (got ${formatMetatype(metadata.metatype)})`,
      );
    }
    return parseGatewayInput(metadata.metatype, value);
  }
}

/**
 * Method-scoped RPC-only interceptor attached by `GatewayRpcModule.forRoot()`
 * to `@MessagePattern` handlers that declare no `@Payload()` parameter.
 */
@Injectable()
export class GatewayNoInputInterceptor implements NestInterceptor {
  intercept(ctx: ExecutionContext, next: CallHandler) {
    if (ctx.getType() !== 'rpc') return next.handle();
    const data: unknown = ctx.switchToRpc().getData();
    if (!data || typeof data !== 'object' || Array.isArray(data))
      throw invalidFields(['data']);
    const keys = Object.keys(data).filter(
      (key) => !(RESERVED_KEYS as readonly string[]).includes(key),
    );
    if (keys.length) throw invalidFields(keys);
    return next.handle();
  }
}

/**
 * Method-scoped RPC-only interceptor attached by `GatewayRpcModule.forRoot()`
 * to every `@MessagePattern` handler so the handler and downstream async work
 * execute inside `RequestContext.run({ requestId, actor })`.
 */
@Injectable()
export class GatewayRequestContextInterceptor implements NestInterceptor {
  intercept(ctx: ExecutionContext, next: CallHandler): Observable<unknown> {
    if (ctx.getType() !== 'rpc') return next.handle();
    const data: unknown = ctx.switchToRpc().getData();
    const record =
      data && typeof data === 'object' && !Array.isArray(data)
        ? (data as Record<string, unknown>)
        : undefined;
    const rawRequestId = record?.requestId;
    const requestId =
      typeof rawRequestId === 'string' && rawRequestId.trim().length > 0
        ? rawRequestId
        : undefined;
    const rawUser = record?.user;
    const rawSub =
      rawUser && typeof rawUser === 'object' && !Array.isArray(rawUser)
        ? (rawUser as Record<string, unknown>).sub
        : undefined;
    const actor: EventActor | undefined =
      typeof rawSub === 'string' && rawSub.trim().length > 0
        ? { type: 'user', id: rawSub }
        : undefined;
    const context: { requestId?: string; actor?: EventActor } = {
      ...(requestId !== undefined ? { requestId } : {}),
      ...(actor !== undefined ? { actor } : {}),
    };
    const pattern = String(ctx.switchToRpc().getContext?.()?.getPattern?.() ??
      Reflect.getMetadata(PATTERN_METADATA, ctx.getHandler?.() ?? {})?.[0] ?? 'unknown');
    return new Observable(subscriber => {
      const started = performance.now();
      return transportObservable(`rpc.server ${pattern}`, record?.[RPC_TRACE_FIELD],
        () => new Observable(inner => RequestContext.run(context, () => next.handle().subscribe(inner))),
        {}, error => RequestContext.run(context, () => {
          const outcome = error === undefined ? 'ok' : rpcOutcome(error);
          const durationMs = performance.now() - started;
          instruments().rpcServerDuration.record(durationMs / 1000, { pattern, outcome });
          if (process.env.LOG_ACCESS !== 'false')
            new JsonLogger('Access').log('rpc.server', { pattern, outcome, durationMs });
        }),
      ).subscribe(subscriber);
    });
  }
}

const sharedPayloadPipe = new GatewayPayloadPipe();
const sharedNoInputInterceptor = new GatewayNoInputInterceptor();
const sharedRequestContextInterceptor = new GatewayRequestContextInterceptor();

function getPrototype(controller: object): object | null {
  if (typeof controller === 'function')
    return (controller.prototype as object | undefined) ?? null;
  return Object.getPrototypeOf(controller) as object | null;
}

function isHttpRouteHandler(handler: object): boolean {
  return (
    Reflect.getMetadata(PATH_METADATA, handler) !== undefined ||
    Reflect.getMetadata(METHOD_METADATA, handler) !== undefined ||
    Reflect.getMetadata(SSE_METADATA, handler) !== undefined
  );
}

function formatHandler(
  controller: object,
  methodName: string,
  handler: object,
): string {
  const controllerName =
    typeof controller === 'function'
      ? controller.name || 'AnonymousController'
      : controller.constructor?.name || 'AnonymousController';
  const patterns: unknown[] =
    Reflect.getMetadata(PATTERN_METADATA, handler) ?? [];
  const patternText = patterns.length
    ? patterns
        .map((pattern) =>
          typeof pattern === 'string' ? pattern : JSON.stringify(pattern),
        )
        .join(', ')
    : '<unknown>';
  return `${controllerName}.${methodName} (pattern: ${patternText})`;
}

function formatMetatype(metatype: unknown): string {
  if (metatype === undefined) return 'undefined';
  if (typeof metatype === 'function')
    return metatype.name || 'anonymous function';
  return String(metatype);
}

function prependMetadata(
  metadataKey: string,
  item: object,
  target: object,
): void {
  const existing =
    (Reflect.getMetadata(metadataKey, target) as unknown[] | undefined) ?? [];
  if (existing.includes(item)) return;
  Reflect.defineMetadata(metadataKey, [item, ...existing], target);
}

export function findGatewayRpcIssues(controllers: object[]): string[] {
  const issues: string[] = [];
  const scanner = new MetadataScanner();
  for (const controller of controllers) {
    if (!controller) continue;
    const prototype = getPrototype(controller);
    if (!prototype) continue;
    for (const methodName of scanner.getAllMethodNames(prototype)) {
      const handler = (prototype as Record<string, object>)[methodName];
      if (
        !handler ||
        Reflect.getMetadata(PATTERN_HANDLER_METADATA, handler) !==
          PatternHandler.MESSAGE
      )
        continue;

      const label = formatHandler(controller, methodName, handler);
      if (isHttpRouteHandler(handler)) {
        issues.push(
          `${label}: dual-protocol handler is not allowed (method cannot be both an HTTP route and a @MessagePattern handler)`,
        );
      }

      const payloadParams = readPayloadParams(prototype, methodName);
      if (payloadParams.length === 0) continue;

      if (payloadParams.length > 1) {
        issues.push(
          `${label}: multiple @Payload() parameters (${payloadParams.length}) are not allowed`,
        );
      }
      for (const param of payloadParams) {
        if (param.data !== undefined) {
          issues.push(
            `${label}: @Payload('${String(param.data)}') property extraction is not allowed; use @Payload() with a concrete DTO class`,
          );
          continue;
        }
        if (!isConcreteDtoClass(param.metatype)) {
          issues.push(
            `${label}: @Payload() parameter must be typed as a concrete DTO class (got ${formatMetatype(param.metatype)})`,
          );
          continue;
        }
        try {
          assertDtoKeys(param.metatype);
        } catch (error) {
          const message =
            error instanceof Error ? error.message : String(error);
          issues.push(`${label}: ${message}`);
        }
      }
    }
  }
  return issues.sort();
}

function wireMessageHandlers(controllers: object[]): void {
  const scanner = new MetadataScanner();
  for (const controller of controllers) {
    if (!controller) continue;
    const prototype = getPrototype(controller);
    if (!prototype) continue;
    for (const methodName of scanner.getAllMethodNames(prototype)) {
      const handler = (prototype as Record<string, object>)[methodName];
      if (
        !handler ||
        Reflect.getMetadata(PATTERN_HANDLER_METADATA, handler) !==
          PatternHandler.MESSAGE
      )
        continue;
      const payloadParams = readPayloadParams(prototype, methodName);
      if (payloadParams.length === 0) {
        prependMetadata(
          INTERCEPTORS_METADATA,
          sharedNoInputInterceptor,
          handler,
        );
      } else {
        prependMetadata(PIPES_METADATA, sharedPayloadPipe, handler);
      }
      prependMetadata(
        INTERCEPTORS_METADATA,
        sharedRequestContextInterceptor,
        handler,
      );
    }
  }
}

@Injectable()
class GatewayRpcBootstrap {
  constructor(private readonly discovery: DiscoveryService) {
    // Validate and wire method-scoped RPC enhancers during DI instantiation
    // (NestFactory.create / createMicroservice / TestingModule.compile) so
    // invalid declarations fail closed BEFORE any HTTP or connected
    // microservice listener can bind or start, while HTTP-only and
    // @EventPattern handlers remain untouched.
    const controllers = this.discovery
      .getControllers()
      .map((wrapper) => wrapper.metatype ?? wrapper.instance)
      .filter(Boolean);
    const issues = findGatewayRpcIssues(controllers);
    if (issues.length) {
      throw new Error(
        `Invalid Gateway RPC @MessagePattern handlers:\n- ${issues.join('\n- ')}`,
      );
    }
    wireMessageHandlers(controllers);
  }
}

@Module({})
export class GatewayRpcModule {
  static forRoot(): DynamicModule {
    return {
      module: GatewayRpcModule,
      imports: [DiscoveryModule],
      providers: [GatewayRpcBootstrap],
    };
  }
}

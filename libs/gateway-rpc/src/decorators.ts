import {
  createParamDecorator,
  UseInterceptors,
  type CallHandler,
  type ExecutionContext,
  type NestInterceptor,
} from '@nestjs/common';
import type { ClassConstructor } from 'class-transformer';
import { RESERVED_KEYS } from './contract';
import type { GatewayActor } from './contract';
import { GatewayInputError, invalidFields } from './errors';
import { parseGatewayInput } from './parse';
export const INPUT_DTO = Symbol('gateway:input-dto');
export const NO_INPUT = Symbol('gateway:no-input');
const read = (ctx: ExecutionContext): Record<string, unknown> =>
  ctx.switchToRpc().getData<Record<string, unknown>>() ?? {};
const inputParam = createParamDecorator(
  (dto: ClassConstructor<object>, ctx: ExecutionContext) =>
    parseGatewayInput(dto, ctx.switchToRpc().getData()),
);
export function GatewayInput<T extends object>(
  dto: ClassConstructor<T>,
): ParameterDecorator {
  return (target, property, index) => {
    if (property === undefined)
      throw new Error('GatewayInput requires a handler');
    Reflect.defineMetadata(
      INPUT_DTO,
      dto,
      (target as Record<string | symbol, object>)[property],
    );
    inputParam(dto)(target, property, index);
  };
}
class NoInputInterceptor implements NestInterceptor {
  intercept(ctx: ExecutionContext, next: CallHandler) {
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
export function NoInput(): MethodDecorator {
  return (target, key, descriptor) => {
    Reflect.defineMetadata(NO_INPUT, true, descriptor.value as object);
    UseInterceptors(NoInputInterceptor)(target, key, descriptor);
  };
}
export const CurrentActor: (options?: {
  optional?: boolean;
}) => ParameterDecorator = createParamDecorator(
  (
    options: { optional?: boolean } | undefined,
    ctx: ExecutionContext,
  ): GatewayActor | undefined => {
    const user = read(ctx).user;
    if (
      user &&
      typeof user === 'object' &&
      typeof (user as Record<string, unknown>).sub === 'string' &&
      (user as Record<string, string>).sub.trim().length > 0 &&
      typeof (user as Record<string, unknown>).iss === 'string' &&
      (user as Record<string, string>).iss.trim().length > 0 &&
      ((user as Record<string, unknown>).permissions === undefined ||
        (Array.isArray((user as Record<string, unknown>).permissions) &&
          ((user as Record<string, unknown>).permissions as unknown[]).every(
            (p) => typeof p === 'string',
          )))
    ) {
      const u = user as { sub: string; iss: string; permissions?: string[] };
      return {
        userId: u.sub,
        issuer: u.iss,
        permissions: new Set(u.permissions ?? []),
      };
    }
    if (options?.optional && user === undefined) return undefined;
    throw new GatewayInputError(401, 'UNAUTHENTICATED', 'Unauthenticated');
  },
);
export const RequestId: () => ParameterDecorator = createParamDecorator(
  (_data: unknown, ctx: ExecutionContext): string | undefined => {
    const value = read(ctx).requestId;
    return typeof value === 'string' ? value : undefined;
  },
);
export const IdempotencyKey: () => ParameterDecorator = createParamDecorator(
  (_data: unknown, ctx: ExecutionContext): string | undefined => {
    const value = read(ctx).idempotencyKey;
    return typeof value === 'string' ? value : undefined;
  },
);

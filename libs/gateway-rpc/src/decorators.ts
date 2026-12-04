import { createParamDecorator, type ExecutionContext } from '@nestjs/common';
import type { GatewayActor } from './contract';
import { GatewayInputError } from './errors';
const read = (ctx: ExecutionContext): Record<string, unknown> =>
  ctx.switchToRpc().getData<Record<string, unknown>>() ?? {};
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

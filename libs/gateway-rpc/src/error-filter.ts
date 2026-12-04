import {
  Catch,
  type ArgumentsHost,
  type ExceptionFilter,
} from '@nestjs/common';
import { RpcException } from '@nestjs/microservices';
import { throwError } from 'rxjs';
import {
  PaginationError,
  type PaginationErrorReason,
} from '@lib-infrastructure/pagination';
import type { GatewayRpcError } from './contract';
import { GatewayInputError } from './errors';

const CLIENT_PAGINATION_REASONS: ReadonlySet<PaginationErrorReason> = new Set([
  'INVALID_CURSOR',
  'CURSOR_MISMATCH',
  'CURSOR_AND_ANCHOR',
  'INVALID_SORT',
  'INVALID_LIMIT',
]);
function valid(value: unknown): value is GatewayRpcError {
  if (!value || typeof value !== 'object') return false;
  const e = value as Record<string, unknown>;
  return (
    typeof e.statusCode === 'number' &&
    Number.isInteger(e.statusCode) &&
    e.statusCode >= 400 &&
    e.statusCode <= 599 &&
    typeof e.code === 'string' &&
    e.code.trim().length > 0 &&
    typeof e.message === 'string'
  );
}
export function statusFromTable(
  table: Record<string, number>,
  fallback = 500,
): (code: string) => number {
  return (code) =>
    Object.prototype.hasOwnProperty.call(table, code) ? table[code] : fallback;
}
export function createGatewayErrorFilter(options: {
  service: string;
  map: (error: unknown) => GatewayRpcError | undefined;
}): new () => ExceptionFilter {
  @Catch()
  class GatewayErrorFilter implements ExceptionFilter {
    catch(error: unknown, host: ArgumentsHost) {
      let candidate: unknown;
      if (error instanceof GatewayInputError) candidate = error.toPayload();
      else if (
        error instanceof PaginationError &&
        CLIENT_PAGINATION_REASONS.has(error.reason)
      )
        candidate = {
          statusCode: 400,
          code: error.code,
          message: error.message,
          details: { reason: error.reason },
        };
      else if (error instanceof RpcException && valid(error.getError()))
        candidate = error.getError();
      else {
        try {
          candidate = options.map(error);
        } catch {
          candidate = undefined;
        }
      }
      const payload: GatewayRpcError = valid(candidate)
        ? {
            statusCode: candidate.statusCode,
            code: candidate.code,
            message: candidate.message,
            ...(candidate.details === undefined
              ? {}
              : { details: candidate.details }),
          }
        : {
            statusCode: 500,
            code: 'INTERNAL_ERROR',
            message: `Internal ${options.service} error`,
          };
      const rpc = host.switchToRpc();
      const data = rpc.getData() as Record<string, unknown> | undefined;
      const context = rpc.getContext() as
        { getPattern?: () => unknown } | undefined;
      const user = data?.user as { sub?: unknown } | undefined;
      console.warn(
        JSON.stringify({
          requestId: data?.requestId ?? null,
          actor: user?.sub ?? null,
          operation: context?.getPattern?.() ?? null,
          status: payload.statusCode,
          code: payload.code,
        }),
      );
      return throwError(() => payload);
    }
  }
  return GatewayErrorFilter;
}

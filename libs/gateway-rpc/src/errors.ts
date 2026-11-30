import type { GatewayRpcError } from './contract';
export class GatewayInputError extends Error {
  readonly statusCode: number;
  readonly code: string;
  readonly details?: unknown;
  constructor(
    statusCode: number,
    code: string,
    message: string,
    details?: unknown,
  ) {
    super(message);
    this.name = 'GatewayInputError';
    this.statusCode = statusCode;
    this.code = code;
    this.details = details;
  }
  toPayload(): GatewayRpcError {
    return {
      statusCode: this.statusCode,
      code: this.code,
      message: this.message,
      ...(this.details === undefined ? {} : { details: this.details }),
    };
  }
}
export function invalidFields(
  fields: string[],
  message = 'Invalid input fields',
): GatewayInputError {
  return new GatewayInputError(400, 'VALIDATION_ERROR', message, {
    fields: [...new Set(fields)].sort(),
  });
}

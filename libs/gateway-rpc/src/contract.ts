export interface GatewayUser {
  sub: string;
  iss: string;
  permissions?: string[];
}
export interface GatewayData {
  [key: string]: unknown;
  user?: GatewayUser;
  requestId: string;
  idempotencyKey?: string;
}
export interface GatewayActor {
  userId: string;
  issuer: string;
  permissions: ReadonlySet<string>;
}
export interface GatewayRpcError {
  statusCode: number;
  code: string;
  message: string;
  details?: unknown;
}
export interface ValidationErrorDetails {
  fields: string[];
}
export const RESERVED_KEYS = ['user', 'requestId', 'idempotencyKey', '__rpcTrace'] as const;
export const UNSAFE_KEYS = ['__proto__', 'constructor', 'prototype'] as const;

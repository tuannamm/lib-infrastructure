import {
  CUSTOM_ROUTE_ARGS_METADATA,
  PARAMTYPES_METADATA,
} from '@nestjs/common/constants';
import { PARAM_ARGS_METADATA } from '@nestjs/microservices/constants';
import { RpcParamtype } from '@nestjs/microservices/enums/rpc-paramtype.enum';
import type { ClassConstructor } from 'class-transformer';

export interface PayloadParamMeta {
  index: number;
  data: unknown;
  metatype: unknown;
}

const PAYLOAD_KEY_PREFIX = `${RpcParamtype.PAYLOAD}:`;

const TYPED_ARRAY_CTOR = Object.getPrototypeOf(Uint8Array) as object;

const NON_DTO_METATYPES = new Set<unknown>([
  Object,
  String,
  Number,
  Boolean,
  Symbol,
  BigInt,
  Array,
  Function,
  Date,
  RegExp,
  Map,
  Set,
  WeakMap,
  WeakSet,
  Promise,
  Error,
  Buffer,
  ArrayBuffer,
  DataView,
]);

export function isConcreteDtoClass(
  metatype: unknown,
): metatype is ClassConstructor<object> {
  if (typeof metatype !== 'function') return false;
  if (NON_DTO_METATYPES.has(metatype)) return false;
  if (!metatype.prototype || typeof metatype.prototype !== 'object')
    return false;
  if (Object.prototype.isPrototypeOf.call(TYPED_ARRAY_CTOR, metatype))
    return false;
  return true;
}

/**
 * Isolated reader for NestJS `@Payload()` parameter metadata.
 * Uses public Nest constants (`PARAM_ARGS_METADATA`, `RpcParamtype.PAYLOAD`,
 * `PARAMTYPES_METADATA`, `CUSTOM_ROUTE_ARGS_METADATA`) to locate every
 * `@Payload()` parameter on a controller method and pair it with its
 * TypeScript `design:paramtypes` metatype.
 */
export function readPayloadParams(
  prototype: object,
  methodName: string,
): PayloadParamMeta[] {
  const args = Reflect.getMetadata(
    PARAM_ARGS_METADATA,
    prototype.constructor,
    methodName,
  ) as Record<string, { index?: unknown; data?: unknown }> | undefined;
  if (!args || typeof args !== 'object') return [];

  const paramTypes = Reflect.getMetadata(
    PARAMTYPES_METADATA,
    prototype,
    methodName,
  ) as unknown[] | undefined;

  const params: PayloadParamMeta[] = [];
  for (const [key, entry] of Object.entries(args)) {
    if (key.includes(CUSTOM_ROUTE_ARGS_METADATA)) continue;
    if (!key.startsWith(PAYLOAD_KEY_PREFIX)) continue;
    const suffix = key.slice(PAYLOAD_KEY_PREFIX.length);
    if (!/^\d+$/.test(suffix)) continue;
    const index =
      typeof entry?.index === 'number' ? entry.index : Number(suffix);
    params.push({
      index,
      data: entry?.data,
      metatype: Array.isArray(paramTypes) ? paramTypes[index] : undefined,
    });
  }
  return params.sort((a, b) => a.index - b.index);
}

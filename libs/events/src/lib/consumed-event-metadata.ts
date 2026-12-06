import type { ClassConstructor } from 'class-transformer';
import { validateEventNames } from './integration-event';

export const CONSUMED_EVENT_METADATA = Symbol('lib:consumed-event');

export interface ConsumedEventOptions<TData extends object = object> {
  type: string;
  action: string;
  version: number;
  data: ClassConstructor<TData>;
}

export interface ConsumedEventMetadata<TData extends object = object> {
  readonly type: string;
  readonly action: string;
  readonly version: number;
  readonly data: ClassConstructor<TData>;
}

const TYPED_ARRAY_CTOR = Object.getPrototypeOf(Uint8Array) as object;

const NON_DATA_CLASSES = new Set<unknown>([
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

export function isConcreteDataClass(
  value: unknown,
): value is ClassConstructor<object> {
  if (typeof value !== 'function') return false;
  if (NON_DATA_CLASSES.has(value)) return false;
  if (!value.prototype || typeof value.prototype !== 'object') return false;
  if (Object.prototype.isPrototypeOf.call(TYPED_ARRAY_CTOR, value)) return false;
  return true;
}

export function getConsumedEventMetadata(
  target: object,
): ConsumedEventMetadata | undefined {
  return Reflect.getMetadata(CONSUMED_EVENT_METADATA, target) as
    | ConsumedEventMetadata
    | undefined;
}

export function validateConsumedEventMetadata(
  handlerLabel: string,
  meta: ConsumedEventMetadata,
): string[] {
  const issues = validateEventNames(handlerLabel, meta);

  if (
    typeof meta.version !== 'number' ||
    !Number.isSafeInteger(meta.version) ||
    meta.version < 1
  ) {
    issues.push(
      `Invalid event version "${String(meta.version)}" on ${handlerLabel} (must be a positive integer)`,
    );
  }

  if (!isConcreteDataClass(meta.data)) {
    issues.push(
      `Invalid event data class on ${handlerLabel} (must be a concrete class constructor)`,
    );
  }

  return issues;
}

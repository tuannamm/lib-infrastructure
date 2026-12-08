import type { ClassConstructor } from 'class-transformer';
import type {
  ActivityBlock,
  ApprovalBlock,
  EventActor,
} from '@lib-infrastructure/core';

export const INTEGRATION_EVENT_METADATA = Symbol('lib:integration-event');
export const EVENT_NAME_PATTERN = /^[a-z][a-z0-9_]*$/;

export interface IntegrationEventOptions<TData extends object = object> {
  type: string;
  action: string;
  version: number;
  data: ClassConstructor<TData>;
  activity?: (data: TData) => ActivityBlock;
  approval?: (data: TData) => ApprovalBlock;
}

export interface IntegrationEventMetadata<TData extends object = object> {
  readonly type: string;
  readonly action: string;
  readonly version: number;
  readonly data: ClassConstructor<TData>;
  readonly activity?: (data: TData) => ActivityBlock;
  readonly approval?: (data: TData) => ApprovalBlock;
}

export type IntegrationEventClass<TData = any> = abstract new (
  data: TData,
) => {
  readonly id: string;
  readonly type: string;
  readonly action: string;
  readonly version: number;
  readonly source: string;
  readonly occurredAt: string;
  readonly correlationId: string;
  readonly causationId?: string;
  readonly actor: EventActor;
  readonly activity?: ActivityBlock;
  readonly approval?: ApprovalBlock;
  readonly data: TData;
};

const decoratedIntegrationEvents = new Set<Function>();

export function IntegrationEvent<TData extends object>(
  options: IntegrationEventOptions<TData>,
): ClassDecorator {
  return (target: Function) => {
    Reflect.defineMetadata(INTEGRATION_EVENT_METADATA, { ...options }, target);
    decoratedIntegrationEvents.add(target);
  };
}

export function getIntegrationEventMetadata(
  target: Function,
): IntegrationEventMetadata<any> | undefined {
  return Reflect.getMetadata(INTEGRATION_EVENT_METADATA, target) as
    | IntegrationEventMetadata<any>
    | undefined;
}

export function getDecoratedIntegrationEvents(): ReadonlySet<Function> {
  return decoratedIntegrationEvents;
}

/** Test utility to isolate dynamically decorated event classes across specs. */
export function resetDecoratedIntegrationEvents(): void {
  decoratedIntegrationEvents.clear();
}

export function isValidEventSegment(value: unknown): value is string {
  return typeof value === 'string' && EVENT_NAME_PATTERN.test(value);
}

export function validateEventNames(
  className: string,
  meta: IntegrationEventMetadata,
): string[] {
  const issues: string[] = [];
  if (!isValidEventSegment(meta.type)) {
    issues.push(
      `Invalid event type "${String(meta.type)}" on ${className} (must match ${EVENT_NAME_PATTERN})`,
    );
  }
  if (!isValidEventSegment(meta.action)) {
    issues.push(
      `Invalid event action "${String(meta.action)}" on ${className} (must match ${EVENT_NAME_PATTERN})`,
    );
  }
  if (
    isValidEventSegment(meta.type) &&
    isValidEventSegment(meta.action) &&
    Buffer.byteLength(`${meta.type}.${meta.action}`) > 255
  ) {
    issues.push(
      `Invalid routing key "${meta.type}.${meta.action}" on ${className} (exceeds 255 bytes)`,
    );
  }
  return issues;
}

export function validateIntegrationEventMetadata(
  target: Function,
  meta: IntegrationEventMetadata,
  baseEventClass: Function,
): string[] {
  const className = target.name || 'AnonymousEvent';
  const issues = validateEventNames(className, meta);

  if (
    typeof meta.version !== 'number' ||
    !Number.isSafeInteger(meta.version) ||
    meta.version < 1
  ) {
    issues.push(
      `Invalid event version "${String(meta.version)}" on ${className} (must be a positive integer)`,
    );
  }
  if (typeof meta.data !== 'function' || !meta.data.prototype) {
    issues.push(
      `Invalid event data class on ${className} (must be a concrete class constructor)`,
    );
  }
  if (meta.activity !== undefined && typeof meta.activity !== 'function') {
    issues.push(
      `Invalid event activity extractor on ${className} (must be a function)`,
    );
  }
  if (meta.approval !== undefined && typeof meta.approval !== 'function') {
    issues.push(
      `Invalid event approval extractor on ${className} (must be a function)`,
    );
  }
  if (!(target.prototype instanceof baseEventClass)) {
    issues.push(`${className} must extend BaseEvent`);
  }
  return issues;
}

export function routingKeyOf(eventClass: Function): string {
  const meta = getIntegrationEventMetadata(eventClass);
  if (!meta) {
    throw new Error(
      `Class "${eventClass?.name || 'Anonymous'}" is not decorated with @IntegrationEvent`,
    );
  }
  const issues = validateEventNames(eventClass.name || 'Anonymous', meta);
  if (issues.length > 0) {
    throw new Error(issues.join('; '));
  }
  return `${meta.type}.${meta.action}`;
}

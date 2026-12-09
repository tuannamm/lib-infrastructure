import { COMMAND_PATTERN_REGEX } from '@lib-infrastructure/rabbitmq';
import type { ClassConstructor } from 'class-transformer';
import { isConcreteDataClass } from './consumed-event-metadata';

export const COMMAND_PATTERN = COMMAND_PATTERN_REGEX;
export const OUTGOING_COMMAND_METADATA = Symbol('lib:outgoing-command');
export interface OutgoingCommandOptions<T extends object = object> {
  target: string;
  pattern: string;
  version: number;
  data: ClassConstructor<T>;
}
export type OutgoingCommandMetadata<T extends object = object> = Readonly<OutgoingCommandOptions<T>>;
const decorated = new Set<Function>();
export function OutgoingCommand<T extends object>(options: OutgoingCommandOptions<T>): ClassDecorator {
  return target => {
    Reflect.defineMetadata(OUTGOING_COMMAND_METADATA, { ...options }, target);
    decorated.add(target);
  };
}
export function getOutgoingCommandMetadata(target: Function): OutgoingCommandMetadata | undefined {
  return Reflect.getMetadata(OUTGOING_COMMAND_METADATA, target);
}
export function getDecoratedOutgoingCommands(): ReadonlySet<Function> { return decorated; }
/** Isolates dynamically declared command classes in tests. */
export function resetDecoratedOutgoingCommands(): void { decorated.clear(); }
export function validCommandName(value: unknown): value is string {
  return typeof value === 'string' && /^[a-zA-Z0-9][a-zA-Z0-9._-]*$/.test(value)
    && Buffer.byteLength(value) <= 255 && !value.startsWith('amq.');
}
function validCommandQueue(value: unknown): value is string {
  return validCommandName(value) && Buffer.byteLength(value + '.dlq') <= 255;
}
export function validateCommandMetadata(meta: Omit<OutgoingCommandMetadata, 'target'>): string[] {
  const issues: string[] = [];
  if (typeof meta.pattern !== 'string' || !COMMAND_PATTERN.test(meta.pattern) || Buffer.byteLength(meta.pattern) > 255) issues.push('Invalid command pattern');
  if (!Number.isSafeInteger(meta.version) || meta.version < 1) issues.push('Invalid command version');
  if (!isConcreteDataClass(meta.data)) issues.push('Invalid command data class');
  return issues;
}
/** Parses boot-time target overrides. Missing targets use their service name as queue. */
export function parseCommandTargets(value: string | undefined): ReadonlyMap<string, string> {
  const targets = new Map<string, string>();
  if (value === undefined || value.trim() === '') return targets;
  for (const entry of value.split(',')) {
    const parts = entry.split('=').map(part => part.trim());
    const [target, queue] = parts;
    if (parts.length !== 2 || !validCommandName(target) || !validCommandQueue(queue) || targets.has(target)) {
      throw new Error('Invalid RABBITMQ_COMMAND_TARGETS: expected unique target=queue entries');
    }
    targets.set(target, queue);
  }
  return targets;
}

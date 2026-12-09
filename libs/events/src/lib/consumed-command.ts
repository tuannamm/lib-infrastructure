import { applyDecorators, SetMetadata, UseInterceptors } from '@nestjs/common';
import { COMMAND_EXTRA, CONSUMED_COMMAND_EXTRA } from '@lib-infrastructure/rabbitmq';
import { EventPattern } from '@nestjs/microservices';
import type { ClassConstructor } from 'class-transformer';
import { EventConsumeInterceptor } from './event-consume.interceptor';

export const CONSUMED_COMMAND_METADATA = Symbol('lib:consumed-command');
export interface ConsumedCommandOptions<T extends object = object> {
  pattern: string;
  version: number;
  data: ClassConstructor<T>;
}
export type ConsumedCommandMetadata = Readonly<ConsumedCommandOptions> & { command: true };
export function getConsumedCommandMetadata(handler: object): ConsumedCommandMetadata | undefined {
  return Reflect.getMetadata(CONSUMED_COMMAND_METADATA, handler);
}
/**
 * Runs a command handler with DTO validation, RequestContext and transactional inbox.
 * External effects such as HTTP or email are not protected by the MongoDB transaction.
 */
export function ConsumedCommand<T extends object>(options: ConsumedCommandOptions<T>): MethodDecorator {
  return applyDecorators(
    EventPattern(options.pattern, { [COMMAND_EXTRA]: true, [CONSUMED_COMMAND_EXTRA]: true }) as MethodDecorator,
    SetMetadata(CONSUMED_COMMAND_METADATA, { ...options, command: true }),
    UseInterceptors(EventConsumeInterceptor),
  );
}

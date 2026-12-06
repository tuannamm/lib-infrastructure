import {
  applyDecorators,
  SetMetadata,
  UseInterceptors,
} from '@nestjs/common';
import { EventPattern } from '@nestjs/microservices';
import {
  CONSUMED_EVENT_METADATA,
  type ConsumedEventMetadata,
  type ConsumedEventOptions,
} from './consumed-event-metadata';
import { EventConsumeInterceptor } from './event-consume.interceptor';

/**
 * Marks a controller method as an idempotent integration event consumer.
 *
 * Combines `@EventPattern('<type>.<action>')` with the event consume pipeline:
 * 1. Verifies `envelope.version === version` (else throws `NonRetryableError('unsupported-version')`).
 * 2. Validates `envelope.data` against the consumer-owned `data` class with
 *    class-validator (`whitelist: true`, extra publisher fields ignored; else
 *    throws `NonRetryableError('invalid-data')`) and passes a validated instance
 *    to `@Payload() event: ConsumedEnvelope<TData>`.
 * 3. Runs inside `RequestContext.run({ requestId: envelope.correlationId, causationId: envelope.id })`.
 * 4. Runs inside `UnitOfWork.run(...)`, atomically inserting an `event_inbox`
 *    record (`_id: '<SERVICE_NAME>:<eventId>'`) with the handler's MongoDB writes.
 *    Duplicate deliveries roll back and return success without calling the handler;
 *    handler errors roll back both business writes and the inbox record.
 *
 * **Important:** External side effects outside MongoDB (HTTP requests, emails,
 * third-party APIs) are NOT protected by the MongoDB inbox transaction and will
 * not be rolled back if the handler or commit fails.
 */
export function ConsumedEvent<TData extends object>(
  options: ConsumedEventOptions<TData>,
): MethodDecorator {
  const pattern = `${String(options?.type ?? '')}.${String(options?.action ?? '')}`;
  const metadata: ConsumedEventMetadata<TData> = {
    type: options?.type,
    action: options?.action,
    version: options?.version,
    data: options?.data,
  };
  return applyDecorators(
    EventPattern(pattern) as MethodDecorator,
    SetMetadata(CONSUMED_EVENT_METADATA, metadata),
    UseInterceptors(EventConsumeInterceptor),
  );
}

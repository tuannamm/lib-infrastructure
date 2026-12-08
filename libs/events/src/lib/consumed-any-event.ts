import { UseInterceptors } from '@nestjs/common';
import { EventPattern } from '@nestjs/microservices';
import {
  ANY_EVENT_EXTRA,
  ANY_EVENT_PATTERN,
  CONSUMED_ANY_EVENT_EXTRA,
} from '@lib-infrastructure/rabbitmq';
import {
  CONSUMED_ANY_EVENT_CONFLICT_METADATA,
  CONSUMED_ANY_EVENT_METADATA,
} from './consumed-event-metadata';
import { EventConsumeInterceptor } from './event-consume.interceptor';

const PATTERN_METADATA = 'microservices:pattern';
const PATTERN_HANDLER_METADATA = 'microservices:handler_type';

/**
 * Marks a controller method as the service's single transactional catch-all
 * integration event consumer for valid exchange events that have no exact
 * `@ConsumedEvent` / `@EventPattern` handler.
 *
 * Runs the same consume pipeline as `@ConsumedEvent` (without class-validator
 * DTO transformation on `data`):
 * 1. Validates envelope fields (`id`, `type`, `action`, `version`, `source`,
 *    `occurredAt`, `correlationId`, `causationId?`, `actor`, `activity?`,
 *    `approval?`) and verifies `data` is a plain object (`Record<string, unknown>`),
 *    passing raw `data` to `@Payload() event: ConsumedEnvelope<Record<string, unknown>>`.
 * 2. Runs inside `RequestContext.run({ requestId: envelope.correlationId, causationId: envelope.id, actor: envelope.actor })`.
 * 3. Runs inside `UnitOfWork.run(...)`, atomically inserting an `event_inbox`
 *    record (`_id: '<SERVICE_NAME>:<eventId>'`) with the handler's MongoDB writes.
 *    Duplicate deliveries roll back and return success without calling the handler;
 *    handler errors roll back both business writes and the inbox record.
 *
 * Does NOT auto-bind any routing keys on the broker. At most one catch-all
 * handler is allowed per service, and it cannot be combined with `@AnyEvent()`.
 *
 * **Important:** External side effects outside MongoDB (HTTP requests, emails,
 * third-party APIs) are NOT protected by the MongoDB inbox transaction and will
 * not be rolled back if the handler or commit fails.
 */
export function ConsumedAnyEvent(): MethodDecorator {
  const eventPattern = EventPattern(ANY_EVENT_PATTERN, {
    [ANY_EVENT_EXTRA]: true,
    [CONSUMED_ANY_EVENT_EXTRA]: true,
  }) as MethodDecorator;
  const interceptor = UseInterceptors(EventConsumeInterceptor);

  return (target, propertyKey, descriptor) => {
    const fn = descriptor?.value;
    if (fn && typeof fn === 'function') {
      const existingPattern = Reflect.getMetadata(PATTERN_METADATA, fn);
      const existingHandlerType = Reflect.getMetadata(
        PATTERN_HANDLER_METADATA,
        fn,
      );
      if (existingPattern !== undefined || existingHandlerType !== undefined) {
        Reflect.defineMetadata(CONSUMED_ANY_EVENT_CONFLICT_METADATA, true, fn);
      }
    }

    const patterned = eventPattern(target, propertyKey, descriptor);
    const activeDescriptor =
      (patterned as PropertyDescriptor | undefined) ?? descriptor;
    const activeFn = activeDescriptor?.value;
    if (activeFn && typeof activeFn === 'function') {
      const prev =
        (Reflect.getMetadata(CONSUMED_ANY_EVENT_METADATA, activeFn) as
          | number
          | undefined) ?? 0;
      Reflect.defineMetadata(CONSUMED_ANY_EVENT_METADATA, prev + 1, activeFn);
    }

    return interceptor(target, propertyKey, activeDescriptor);
  };
}

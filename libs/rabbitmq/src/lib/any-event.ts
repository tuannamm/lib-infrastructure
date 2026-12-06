import { EventPattern } from '@nestjs/microservices';

export const ANY_EVENT_EXTRA = '__rmqAnyEvent';
export const ANY_EVENT_PATTERN = '__rmq_any_event__';

/**
 * Marks a controller method as the service's single catch-all consumer for
 * valid exchange events that have no exact `@EventPattern` / `@ConsumedEvent` handler.
 *
 * Does NOT auto-bind any routing keys on the broker.
 */
export function AnyEvent(): MethodDecorator {
  return EventPattern(ANY_EVENT_PATTERN, {
    [ANY_EVENT_EXTRA]: true,
  }) as MethodDecorator;
}

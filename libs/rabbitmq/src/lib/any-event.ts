import { EventPattern } from '@nestjs/microservices';

export const ANY_EVENT_EXTRA = '__rmqAnyEvent';
export const ANY_EVENT_DIRECT_EXTRA = '__rmqAnyEventDirect';
export const CONSUMED_ANY_EVENT_EXTRA = '__rmqConsumedAnyEvent';
export const ANY_EVENT_PATTERN = '__rmq_any_event__';
export const ANY_EVENT_DECORATOR_METADATA = Symbol.for('lib:rmq:any-event');

/**
 * Marks a controller method as the service's single catch-all consumer for
 * valid exchange events that have no exact `@EventPattern` / `@ConsumedEvent` handler.
 *
 * Does NOT auto-bind any routing keys on the broker.
 */
export function AnyEvent(): MethodDecorator {
  const eventPattern = EventPattern(ANY_EVENT_PATTERN, {
    [ANY_EVENT_EXTRA]: true,
    [ANY_EVENT_DIRECT_EXTRA]: true,
  }) as MethodDecorator;
  return (target, propertyKey, descriptor) => {
    const result = eventPattern(target, propertyKey, descriptor);
    const fn =
      (result as PropertyDescriptor | undefined)?.value ?? descriptor?.value;
    if (fn && typeof fn === 'function') {
      const prev =
        (Reflect.getMetadata(ANY_EVENT_DECORATOR_METADATA, fn) as
          | number
          | undefined) ?? 0;
      Reflect.defineMetadata(ANY_EVENT_DECORATOR_METADATA, prev + 1, fn);
    }
    return result;
  };
}

export function getAnyEventDecoratorCount(target: object): number {
  return (
    (Reflect.getMetadata(ANY_EVENT_DECORATOR_METADATA, target) as
      | number
      | undefined) ?? 0
  );
}

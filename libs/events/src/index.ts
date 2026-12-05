export { BaseEvent } from './lib/base-event';
export {
  IntegrationEvent,
  routingKeyOf,
  resetDecoratedIntegrationEvents,
  type IntegrationEventClass,
  type IntegrationEventMetadata,
  type IntegrationEventOptions,
} from './lib/integration-event';
export { EventPublishModule } from './lib/event-publish.module';
export { EventRegistry } from './lib/event-registry';
export { OutboxEventPublisher } from './lib/outbox-publisher';
export { OutboxRelayService } from './lib/outbox-relay';
export {
  EventOutsideTransactionError,
  EventValidationError,
} from './lib/errors';
export {
  OUTBOX_COLLECTION,
  OUTBOX_TTL_SECONDS,
  type EventEnvelope,
  type EventPublishModuleOptions,
  type EventRelayOptions,
  type OutboxRecord,
  type OutboxStatus,
} from './lib/contracts';
export {
  OutboxSafeLogger,
  formatOutboxError,
  type FormatOutboxErrorOptions,
  type OutboxErrorCategory,
  type OutboxLastError,
  type OutboxLogPayload,
} from './lib/safe-error';

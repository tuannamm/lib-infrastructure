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
export { EventConsumeModule } from './lib/event-consume.module';
export { ConsumedEvent } from './lib/consumed-event';
export { ConsumedAnyEvent } from './lib/consumed-any-event';
export {
  type ConsumedEventMetadata,
  type ConsumedEventOptions,
} from './lib/consumed-event-metadata';
export {
  EventConsumeInterceptor,
  EventConsumeRuntime,
} from './lib/event-consume.interceptor';
export { EventRegistry } from './lib/event-registry';
export { OutboxEventPublisher } from './lib/outbox-publisher';
export { OutboxRelayService } from './lib/outbox-relay';
export {
  EventOutsideTransactionError,
  EventValidationError,
} from './lib/errors';
export {
  INBOX_COLLECTION,
  INBOX_TTL_SECONDS,
  OUTBOX_COLLECTION,
  OUTBOX_TTL_SECONDS,
  type ActivityBlock,
  type ApprovalBlock,
  type ConsumedEnvelope,
  type EventActor,
  type EventConsumeModuleOptions,
  type EventEnvelope,
  type EventPublishModuleOptions,
  type EventRelayOptions,
  type InboxRecord,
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

export { BaseCommand } from './lib/base-command';
export { OutgoingCommand, parseCommandTargets, resetDecoratedOutgoingCommands, type OutgoingCommandOptions, type OutgoingCommandMetadata } from './lib/outgoing-command';
export { CommandRegistry } from './lib/command-registry';
export { CommandBus } from './lib/command-bus';
export { CommandPublishModule } from './lib/command-publish.module';
export { CommandOutsideTransactionError, CommandValidationError } from './lib/errors';
export { ConsumedCommand, type ConsumedCommandOptions } from './lib/consumed-command';
export type { CommandEnvelope, ConsumedCommandEnvelope, CommandTransport } from './lib/contracts';

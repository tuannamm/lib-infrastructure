export { RabbitMQModule } from './lib/rabbitmq.module';
export {
  RabbitMQService,
  type PublishEventOptions,
  type PublishCommandOptions,
} from './lib/rabbitmq.service';
export { startRabbitMQ } from './lib/bootstrap';
export {
  resolveRabbitMQOptions,
  type RabbitMQOptions,
  type RabbitMQAsyncOptions,
} from './lib/options';

export {
  EVENT_VERSION_HEADER,
  eventRoutingKey,
  type ActivityBlock,
  type EventActor,
  type RmqEvent,
} from './lib/event';
export {
  COMMAND_HEADER,
  COMMAND_VERSION_HEADER,
  COMMAND_EXTRA,
  CONSUMED_COMMAND_EXTRA,
  COMMAND_PATTERN_REGEX,
  CommandPattern,
  getCommandPatternDecoratorCount,
  commandPattern,
  isValidCommandPattern,
  UnroutableCommandError,
  isUnroutableCommandError,
  type UnroutableCommandErrorDetails,
  type RmqCommand,
} from './lib/command';
export {
  ANY_EVENT_EXTRA,
  ANY_EVENT_PATTERN,
  CONSUMED_ANY_EVENT_EXTRA,
  AnyEvent,
  getAnyEventDecoratorCount,
} from './lib/any-event';
export { RabbitMQLogger, formatRabbitMQLog } from './lib/safe-logger';

export {
  NonRetryableError,
  isNonRetryableError,
} from './lib/non-retryable-error';

export { markDuplicateDelivery } from './lib/non-retryable-error';

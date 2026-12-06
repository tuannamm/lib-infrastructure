export { RabbitMQModule } from './lib/rabbitmq.module';
export {
  RabbitMQService,
  type PublishEventOptions,
} from './lib/rabbitmq.service';
export { startRabbitMQ } from './lib/bootstrap';
export {
  resolveRabbitMQOptions,
  type RabbitMQOptions,
  type RabbitMQAsyncOptions,
} from './lib/options';

export { EVENT_VERSION_HEADER, type RmqEvent } from './lib/event';
export { RabbitMQLogger, formatRabbitMQLog } from './lib/safe-logger';

export {
  NonRetryableError,
  isNonRetryableError,
} from './lib/non-retryable-error';

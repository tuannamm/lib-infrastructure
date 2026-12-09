import {
  Catch,
  type ArgumentsHost,
  type INestApplication,
} from '@nestjs/common';
import {
  BaseRpcExceptionFilter,
  type RmqContext,
} from '@nestjs/microservices';
import { throwError } from 'rxjs';
import { isNonRetryableError } from './non-retryable-error';
import { EVENT_HEADER } from './event';
import { COMMAND_HEADER } from './command';
import type { MicroserviceOptions } from '@nestjs/microservices';
import { RabbitMQService } from './rabbitmq.service';
import { RabbitMQConfigurationError } from './server';
import { withDeadline } from './options';

// Nest's default filter replaces ordinary Errors with a generic RPC response.
// Inspect every exception (including ordinary Errors wrapping a NonRetryableError
// cause) on exchange events before that conversion; delegate everything else to base.
@Catch()
class NonRetryableEventFilter extends BaseRpcExceptionFilter {
  constructor(private readonly exchange: string) {
    super();
  }
  override catch(error: unknown, host: ArgumentsHost) {
    const rpcContext = host.switchToRpc().getContext<RmqContext>();
    const message =
      typeof rpcContext?.getMessage === 'function'
        ? rpcContext.getMessage()
        : undefined;
    const isExchangeEvent = Boolean(
      this.exchange &&
        message &&
        (message.fields?.exchange === this.exchange ||
          message.properties?.headers?.[EVENT_HEADER] === 1),
    );
    const isCommand = Boolean(
      message && message.properties?.headers?.[COMMAND_HEADER] === 1,
    );
    if (isNonRetryableError(error) && (isExchangeEvent || isCommand)) {
      return throwError(() => error);
    }
    return super.catch(error, host);
  }
}

/** Call once before startAllMicroservices(); this helper starts only the RMQ listener. */
export async function startRabbitMQ(app: INestApplication): Promise<void> {
  const rabbit = app.get(RabbitMQService);
  const listener = app.connectMicroservice<MicroserviceOptions>(
    { strategy: rabbit.server },
    { deferInitialization: true },
  );
  listener.useGlobalFilters(
    new NonRetryableEventFilter(rabbit.options.exchange),
  );
  try {
    await withDeadline(
      listener.listen(),
      rabbit.options.startupTimeoutMs,
      'startup',
    );
  } catch (error) {
    await app.close();
    if (error instanceof RabbitMQConfigurationError) {
      throw error;
    }
    throw new Error(
      'RabbitMQ startup failed; check configuration and broker availability',
    );
  }
}

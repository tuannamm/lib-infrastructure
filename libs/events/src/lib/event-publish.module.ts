import {
  Injectable,
  Module,
  type DynamicModule,
  type OnModuleInit,
} from '@nestjs/common';
import { DiscoveryModule, DiscoveryService, ModuleRef } from '@nestjs/core';
import { EventBus } from '@nestjs/cqrs';
import {
  getDatabaseConnectionToken,
  type DatabaseConnection,
} from '@lib-infrastructure/database';
import {
  EVENT_PUBLISH_OPTIONS,
  resolveEventPublishOptions,
  type EventPublishModuleOptions,
} from './contracts';
import { EventRegistry } from './event-registry';
import {
  getDecoratedIntegrationEvents,
  type IntegrationEventClass,
} from './integration-event';
import { CommandBus } from './command-bus';
import { CommandRegistry } from './command-registry';
import { CommandFeatureRegistration } from './command-publish.module';
import { getDecoratedOutgoingCommands } from './outgoing-command';
import { OutboxEventPublisher } from './outbox-publisher';
import { OutboxRelayService } from './outbox-relay';

class EventFeatureRegistration {
  constructor(readonly events: readonly Function[]) {}
}

@Module({})
class EventPublishFeatureModule {}

@Injectable()
class EventPublishBootstrap implements OnModuleInit {
  private installed = false;

  constructor(
    private readonly publisher: OutboxEventPublisher,
    private readonly moduleRef: ModuleRef,
    private readonly eventBus?: EventBus,
  ) {
    if (this.eventBus) {
      this.installPublisher(this.eventBus);
    }
  }

  onModuleInit(): void {
    if (this.installed) return;
    let bus = this.eventBus;
    if (!bus) {
      try {
        bus = this.moduleRef.get(EventBus, { strict: false });
      } catch {
        bus = undefined;
      }
    }
    if (!bus) {
      throw new Error(
        'EventBus not found. Import CqrsModule.forRoot() or CqrsModule alongside EventPublishModule.',
      );
    }
    this.installPublisher(bus);
  }

  private installPublisher(bus: EventBus): void {
    if (this.installed) return;
    const current = bus.publisher;
    if (current !== this.publisher) {
      this.publisher.setFallbackPublisher(current);
      bus.publisher = this.publisher;
    }
    this.installed = true;
  }
}

/**
 * Transactional outbox event publishing module for NestJS CQRS EventBus.
 *
 * Inside `uow.run(...)`, callers may invoke `eventBus.publish(new MyEvent(...))`
 * without `await`: transaction validation, DTO validation, and `UnitOfWork.beforeCommit`
 * outbox enlistment all execute synchronously at publish time, while local CQRS
 * `@EventsHandler` dispatch runs in `UnitOfWork.afterCommit`.
 */
@Module({})
export class EventPublishModule {
  static forRoot(options: EventPublishModuleOptions = {}): DynamicModule {
    const resolved = resolveEventPublishOptions(options);
    const connectionToken = getDatabaseConnectionToken(resolved.connectionName);
    return {
      module: EventPublishModule,
      global: true,
      imports: [DiscoveryModule],
      providers: [
        { provide: EVENT_PUBLISH_OPTIONS, useValue: resolved },
        EventRegistry,
        CommandBus,
        {
          provide: CommandRegistry,
          inject: [DiscoveryService, { token: connectionToken, optional: true }],
          useFactory: async (discovery: DiscoveryService, connection?: DatabaseConnection) => {
            const registry = new CommandRegistry();
            const classes = discovery.getProviders().map(wrapper => wrapper.instance)
              .filter((value): value is CommandFeatureRegistration => value instanceof CommandFeatureRegistration)
              .flatMap(value => value.commands);
            try {
              registry.registerAndValidate(classes, getDecoratedOutgoingCommands(), process.env.SERVICE_NAME);
            } catch (error) {
              if (connection && typeof connection.close === 'function') {
                await connection.close().catch(() => undefined);
              }
              throw error;
            }
            return registry;
          },
        },
        OutboxEventPublisher,
        OutboxRelayService,
        {
          provide: EventPublishBootstrap,
          inject: [
            DiscoveryService,
            EventRegistry,
            OutboxEventPublisher,
            ModuleRef,
            { token: EventBus, optional: true },
            { token: connectionToken, optional: true },
          ],
          useFactory: async (
            discovery: DiscoveryService,
            registry: EventRegistry,
            publisher: OutboxEventPublisher,
            moduleRef: ModuleRef,
            eventBus?: EventBus,
            connection?: DatabaseConnection,
          ) => {
            const featureClasses = discovery
              .getProviders()
              .map((wrapper) => wrapper.instance)
              .filter(
                (instance): instance is EventFeatureRegistration =>
                  instance instanceof EventFeatureRegistration,
              )
              .flatMap((registration) => registration.events);

            try {
              registry.registerAndValidate(
                featureClasses,
                getDecoratedIntegrationEvents(),
                process.env.SERVICE_NAME,
              );
            } catch (error) {
              // Nest does not invoke shutdown hooks when DI instantiation aborts;
              // close this aborted module's database connection before rethrowing.
              if (connection && typeof connection.close === 'function') {
                await connection.close().catch(() => undefined);
              }
              throw error;
            }

            return new EventPublishBootstrap(publisher, moduleRef, eventBus);
          },
        },
      ],
      exports: [EVENT_PUBLISH_OPTIONS, CommandBus, CommandRegistry, EventRegistry, OutboxEventPublisher, OutboxRelayService],
    };
  }

  static forFeature(
    events: readonly IntegrationEventClass[],
  ): DynamicModule {
    const token = Symbol('EVENT_PUBLISH_FEATURE');
    return {
      module: EventPublishFeatureModule,
      providers: [
        {
          provide: token,
          useValue: new EventFeatureRegistration(events),
        },
      ],
    };
  }
}

import { Module, type DynamicModule } from '@nestjs/common';
import type { BaseCommand } from './base-command';

export class CommandFeatureRegistration {
  constructor(readonly commands: readonly Function[]) {}
}

/**
 * Registers outgoing commands alongside EventPublishModule.forRoot(), which owns
 * the shared outbox relay, CommandBus and connection options.
 */
@Module({})
export class CommandPublishModule {
  static forFeature(
    commands: readonly (abstract new (data: any) => BaseCommand<any>)[],
  ): DynamicModule {
    return {
      module: CommandPublishModule,
      providers: [{
        provide: Symbol('COMMAND_FEATURE'),
        useValue: new CommandFeatureRegistration(commands),
      }],
    };
  }
}

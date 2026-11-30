import {
  Injectable,
  Module,
  type DynamicModule,
  type OnApplicationBootstrap,
} from '@nestjs/common';
import {
  DiscoveryModule,
  DiscoveryService,
  MetadataScanner,
} from '@nestjs/core';
import {
  PATTERN_HANDLER_METADATA,
  PATTERN_METADATA,
} from '@nestjs/microservices/constants';
import { PatternHandler } from '@nestjs/microservices/enums/pattern-handler.enum';
import { INPUT_DTO, NO_INPUT } from './decorators';
import { assertDtoKeys } from './parse';
export function findHandlersMissingInput(controllers: object[]): string[] {
  const missing: string[] = [];
  const scanner = new MetadataScanner();
  for (const controller of controllers) {
    if (!controller) continue;
    const prototype =
      typeof controller === 'function'
        ? controller.prototype
        : (Object.getPrototypeOf(controller) as object);
    for (const key of scanner.getAllMethodNames(prototype)) {
      const handler = (prototype as Record<string, object>)[key];
      if (
        Reflect.getMetadata(PATTERN_HANDLER_METADATA, handler) !==
        PatternHandler.MESSAGE
      )
        continue;
      const dto = Reflect.getMetadata(INPUT_DTO, handler);
      if (dto && Reflect.getMetadata(NO_INPUT, handler))
        throw new Error(
          `Handler ${key} cannot use both GatewayInput and NoInput`,
        );
      if (dto) assertDtoKeys(dto);
      if (!dto && !Reflect.getMetadata(NO_INPUT, handler)) {
        const patterns: unknown[] =
          Reflect.getMetadata(PATTERN_METADATA, handler) ?? [];
        missing.push(
          ...patterns.map((pattern) =>
            typeof pattern === 'string' ? pattern : JSON.stringify(pattern),
          ),
        );
      }
    }
  }
  return missing.sort();
}
@Injectable()
class InputRegistry implements OnApplicationBootstrap {
  constructor(private readonly discovery: DiscoveryService) {}
  onApplicationBootstrap(): void {
    const missing = findHandlersMissingInput(
      this.discovery
        .getControllers()
        .map((wrapper) => wrapper.metatype ?? wrapper.instance)
        .filter(Boolean),
    );
    if (missing.length)
      throw new Error(
        `MessagePattern handlers missing GatewayInput or NoInput: ${missing.join(', ')}`,
      );
  }
}
@Module({})
export class GatewayRpcModule {
  static forRoot(): DynamicModule {
    return {
      module: GatewayRpcModule,
      imports: [DiscoveryModule],
      providers: [InputRegistry],
    };
  }
}

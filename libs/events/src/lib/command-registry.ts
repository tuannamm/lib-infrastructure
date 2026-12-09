import { Injectable } from '@nestjs/common';
import { BaseCommand } from './base-command';
import { getOutgoingCommandMetadata, parseCommandTargets, validCommandName, validateCommandMetadata, type OutgoingCommandMetadata } from './outgoing-command';

@Injectable()
export class CommandRegistry {
  source = '';
  private readonly classes = new Map<Function, OutgoingCommandMetadata>();
  private targets: ReadonlyMap<string, string> = new Map();
  registerAndValidate(classes: readonly Function[], decorated: ReadonlySet<Function>, source: string | undefined, overrides = process.env.RABBITMQ_COMMAND_TARGETS): void {
    if (!source?.trim()) throw new Error('SERVICE_NAME is required to boot CommandPublishModule');
    const targets = parseCommandTargets(overrides);
    const next = new Map<Function, OutgoingCommandMetadata>();
    const keys = new Map<string, Function>();
    const issues: string[] = [];
    for (const cls of classes) {
      const meta = typeof cls === 'function' ? getOutgoingCommandMetadata(cls) : undefined;
      if (!meta) { issues.push('CommandPublishModule.forFeature expects @OutgoingCommand classes'); continue; }
      issues.push(...validateCommandMetadata(meta));
      if (!validCommandName(meta.target)) issues.push('Invalid command target');
      const queue = targets.get(meta.target) ?? meta.target;
      if (typeof queue !== 'string' || Buffer.byteLength(queue + '.dlq') > 255) issues.push('Invalid command destination queue');
      if (!(cls.prototype instanceof BaseCommand)) issues.push('Command must extend BaseCommand');
      const key = JSON.stringify([meta.target, meta.pattern, meta.version]);
      if (keys.has(key) && keys.get(key) !== cls) issues.push('Duplicate @OutgoingCommand target/pattern/version');
      keys.set(key, cls);
      next.set(cls, meta);
    }
    for (const cls of decorated) {
      if (!next.has(cls)) issues.push(cls.name + ' is decorated with @OutgoingCommand but not registered via CommandPublishModule.forFeature()');
    }
    if (issues.length) throw new Error(issues.join('; '));
    this.source = source.trim();
    this.targets = targets;
    this.classes.clear();
    for (const [cls, meta] of next) this.classes.set(cls, meta);
  }
  getMetadata(cls: Function): OutgoingCommandMetadata | undefined { return this.classes.get(cls); }
  queueFor(target: string): string { return this.targets.get(target) ?? target; }
}

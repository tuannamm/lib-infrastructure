import { Injectable } from '@nestjs/common';
import { BaseEvent } from './base-event';
import {
  getIntegrationEventMetadata,
  validateIntegrationEventMetadata,
  type IntegrationEventMetadata,
} from './integration-event';

@Injectable()
export class EventRegistry {
  private _source = '';
  private readonly byClass = new Map<Function, IntegrationEventMetadata>();
  private readonly byKey = new Map<string, Function>();

  get source(): string {
    return this._source;
  }

  registerAndValidate(
    featureClasses: readonly Function[],
    decoratedClasses: ReadonlySet<Function>,
    serviceName: string | undefined,
  ): void {
    const trimmedSource = serviceName?.trim() ?? '';
    if (!trimmedSource) {
      throw new Error(
        'SERVICE_NAME environment variable is required to boot EventPublishModule',
      );
    }

    const issues: string[] = [];
    const nextByClass = new Map<Function, IntegrationEventMetadata>();
    const nextByKey = new Map<string, Function>();

    for (const eventClass of featureClasses) {
      const className = eventClass?.name || 'AnonymousEvent';
      if (typeof eventClass !== 'function') {
        issues.push('EventPublishModule.forFeature expects event class constructors');
        continue;
      }
      const meta = getIntegrationEventMetadata(eventClass);
      if (!meta) {
        issues.push(
          `Class "${className}" passed to EventPublishModule.forFeature is missing @IntegrationEvent decorator`,
        );
        continue;
      }
      const metaIssues = validateIntegrationEventMetadata(
        eventClass,
        meta,
        BaseEvent,
      );
      if (metaIssues.length > 0) {
        issues.push(...metaIssues);
        continue;
      }

      const key = `${meta.type}.${meta.action}.${meta.version}`;
      const existing = nextByKey.get(key);
      if (existing && existing !== eventClass) {
        issues.push(
          `Duplicate @IntegrationEvent registration for "${key}": ${existing.name} and ${className}`,
        );
        continue;
      }
      nextByKey.set(key, eventClass);
      nextByClass.set(eventClass, meta);
    }

    for (const decorated of decoratedClasses) {
      if (!nextByClass.has(decorated)) {
        const meta = getIntegrationEventMetadata(decorated);
        const className = decorated.name || 'AnonymousEvent';
        const suffix = meta ? ` (${meta.type}.${meta.action}.v${meta.version})` : '';
        issues.push(
          `Class "${className}"${suffix} is decorated with @IntegrationEvent but not registered via EventPublishModule.forFeature()`,
        );
      }
    }

    if (issues.length > 0) {
      throw new Error(
        `Invalid EventPublishModule configuration:\n- ${issues.join('\n- ')}`,
      );
    }

    this._source = trimmedSource;
    this.byClass.clear();
    this.byKey.clear();
    for (const [cls, meta] of nextByClass) {
      this.byClass.set(cls, meta);
    }
    for (const [key, cls] of nextByKey) {
      this.byKey.set(key, cls);
    }
  }

  getMetadata(eventClass: Function): IntegrationEventMetadata | undefined {
    return this.byClass.get(eventClass);
  }

  isRegistered(eventClass: Function): boolean {
    return this.byClass.has(eventClass);
  }

  listRegistered(): ReadonlyArray<{
    eventClass: Function;
    metadata: IntegrationEventMetadata;
  }> {
    return [...this.byClass.entries()].map(([eventClass, metadata]) => ({
      eventClass,
      metadata,
    }));
  }
}

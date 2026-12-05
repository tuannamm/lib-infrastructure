import 'reflect-metadata';
import { IsString } from 'class-validator';
import { RequestContext } from '@lib-infrastructure/core';
import {
  BaseEvent,
  IntegrationEvent,
  routingKeyOf,
  resetDecoratedIntegrationEvents,
} from '../src';

const UUID_V4 =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
const ISO_UTC_MS = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;

class SampleData {
  @IsString()
  taskId!: string;
}

describe('BaseEvent & @IntegrationEvent & routingKeyOf', () => {
  const originalServiceName = process.env.SERVICE_NAME;

  beforeEach(() => {
    process.env.SERVICE_NAME = 'w-resource-management';
    resetDecoratedIntegrationEvents();
  });

  afterAll(() => {
    if (originalServiceName === undefined) {
      delete process.env.SERVICE_NAME;
    } else {
      process.env.SERVICE_NAME = originalServiceName;
    }
    resetDecoratedIntegrationEvents();
  });

  it('auto-populates id, type, action, version, source, occurredAt, correlationId, and data', () => {
    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: SampleData,
    })
    class TaskCompletedEvent extends BaseEvent<SampleData> {}

    const event = new TaskCompletedEvent({ taskId: 'task-1' });

    expect(event.id).toMatch(UUID_V4);
    expect(event.type).toBe('task');
    expect(event.action).toBe('completed');
    expect(event.version).toBe(1);
    expect(event.source).toBe('w-resource-management');
    expect(event.occurredAt).toMatch(ISO_UTC_MS);
    expect(event.correlationId).toBe(event.id);
    expect(event.causationId).toBeUndefined();
    expect(event.data).toEqual({ taskId: 'task-1' });
  });

  it('inherits correlationId and causationId from RequestContext when active', () => {
    @IntegrationEvent({
      type: 'time_entry',
      action: 'submitted_for_review',
      version: 2,
      data: SampleData,
    })
    class TimeEntrySubmittedEvent extends BaseEvent<SampleData> {}

    const causation = '11111111-1111-4111-8111-111111111111';
    const event = RequestContext.run(
      { requestId: 'req-abc-123', causationId: causation },
      () => new TimeEntrySubmittedEvent({ taskId: 'task-2' }),
    );

    expect(event.correlationId).toBe('req-abc-123');
    expect(event.causationId).toBe(causation);
  });

  it('falls back to event id when RequestContext has blank requestId', () => {
    @IntegrationEvent({
      type: 'task',
      action: 'reopened',
      version: 1,
      data: SampleData,
    })
    class TaskReopenedEvent extends BaseEvent<SampleData> {}

    const event = RequestContext.run(
      { requestId: '   ' },
      () => new TaskReopenedEvent({ taskId: 'task-3' }),
    );

    expect(event.correlationId).toBe(event.id);
    expect(event.causationId).toBeUndefined();
  });

  it('allows instantiating an undecorated BaseEvent subclass for local-only events', () => {
    class LocalOnlyEvent extends BaseEvent<{ ok: boolean }> {}

    const event = new LocalOnlyEvent({ ok: true });
    expect(event.id).toMatch(UUID_V4);
    expect(event.occurredAt).toMatch(ISO_UTC_MS);
    expect(event.data).toEqual({ ok: true });
  });

  it('routingKeyOf returns <type>.<action> and rejects undecorated or invalid classes', () => {
    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: SampleData,
    })
    class ValidEvent extends BaseEvent<SampleData> {}

    class UndecoratedEvent extends BaseEvent<SampleData> {}

    @IntegrationEvent({
      type: 'BadType',
      action: 'completed',
      version: 1,
      data: SampleData,
    })
    class InvalidNameEvent extends BaseEvent<SampleData> {}

    expect(routingKeyOf(ValidEvent)).toBe('task.completed');
    expect(() => routingKeyOf(UndecoratedEvent)).toThrow(/IntegrationEvent/);
    expect(() => routingKeyOf(InvalidNameEvent)).toThrow(/type|invalid/i);
  });
});

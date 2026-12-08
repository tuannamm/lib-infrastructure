import 'reflect-metadata';
import { IsString } from 'class-validator';
import { RequestContext } from '@lib-infrastructure/core';
import {
  BaseEvent,
  IntegrationEvent,
  routingKeyOf,
  resetDecoratedIntegrationEvents,
  type ActivityBlock,
  type ApprovalBlock,
  type EventActor,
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
    expect(event.actor).toEqual({
      type: 'system',
      id: 'w-resource-management',
    });
    expect(event.activity).toBeUndefined();
    expect(event.approval).toBeUndefined();
    expect(event.data).toEqual({ taskId: 'task-1' });
  });

  it('inherits correlationId, causationId, and actor from RequestContext when active', () => {
    @IntegrationEvent({
      type: 'time_entry',
      action: 'submitted_for_review',
      version: 2,
      data: SampleData,
    })
    class TimeEntrySubmittedEvent extends BaseEvent<SampleData> {}

    const causation = '11111111-1111-4111-8111-111111111111';
    const userActor: EventActor = { type: 'user', id: 'user-sub-77' };
    const event = RequestContext.run(
      { requestId: 'req-abc-123', causationId: causation, actor: userActor },
      () => new TimeEntrySubmittedEvent({ taskId: 'task-2' }),
    );

    expect(event.correlationId).toBe('req-abc-123');
    expect(event.causationId).toBe(causation);
    expect(event.actor).toEqual({ type: 'user', id: 'user-sub-77' });
  });

  it('evaluates @IntegrationEvent activity extractor in BaseEvent constructor (with and without scope)', () => {
    class RichTaskData {
      @IsString()
      taskId!: string;
      @IsString()
      taskTitle!: string;
      @IsString()
      projectId?: string;
      @IsString()
      projectName?: string;
    }

    @IntegrationEvent({
      type: 'task',
      action: 'completed',
      version: 1,
      data: RichTaskData,
      activity: (data): ActivityBlock => ({
        target: { type: 'task', id: data.taskId, label: data.taskTitle },
        ...(data.projectId && data.projectName
          ? { scope: { projectId: data.projectId, label: data.projectName } }
          : {}),
      }),
    })
    class ScopedTaskEvent extends BaseEvent<RichTaskData> {}

    const withScope = new ScopedTaskEvent({
      taskId: 't-1',
      taskTitle: 'Build feed',
      projectId: 'p-1',
      projectName: 'Core',
    });
    expect(withScope.activity).toEqual({
      target: { type: 'task', id: 't-1', label: 'Build feed' },
      scope: { projectId: 'p-1', label: 'Core' },
    });

    const withoutScope = new ScopedTaskEvent({
      taskId: 't-2',
      taskTitle: 'Global task',
    });
    expect(withoutScope.activity).toEqual({
      target: { type: 'task', id: 't-2', label: 'Global task' },
    });
  });

  it('evaluates @IntegrationEvent approval extractor in BaseEvent constructor (request, reassign, with activity, and throwing extractor)', () => {
    class ApprovalEventData {
      @IsString()
      id!: string;
      @IsString()
      label!: string;
      @IsString()
      projectId?: string;
      @IsString()
      projectName?: string;
      approvers!: string[];
    }

    @IntegrationEvent({
      type: 'timesheet',
      action: 'submitted',
      version: 1,
      data: ApprovalEventData,
      activity: (d): ActivityBlock => ({
        target: { type: 'timesheet', id: d.id, label: d.label },
        ...(d.projectId && d.projectName
          ? { scope: { projectId: d.projectId, label: d.projectName } }
          : {}),
      }),
      approval: (d): ApprovalBlock => ({
        intent: 'request',
        subject: { type: 'timesheet', id: d.id, label: d.label },
        ...(d.projectId && d.projectName
          ? { scope: { projectId: d.projectId, label: d.projectName } }
          : {}),
        approvers: d.approvers,
      }),
    })
    class TimesheetSubmittedEvent extends BaseEvent<ApprovalEventData> {}

    @IntegrationEvent({
      type: 'project',
      action: 'manager_changed',
      version: 1,
      data: ApprovalEventData,
      approval: (d): ApprovalBlock => ({
        intent: 'reassign',
        scope: { projectId: d.projectId!, label: d.projectName! },
        approvers: d.approvers,
      }),
    })
    class ProjectManagerChangedEvent extends BaseEvent<ApprovalEventData> {}

    @IntegrationEvent({
      type: 'timesheet',
      action: 'broken_approval',
      version: 1,
      data: ApprovalEventData,
      approval: () => {
        throw new Error('boom');
      },
    })
    class BrokenApprovalEvent extends BaseEvent<ApprovalEventData> {}

    const reqWithScope = new TimesheetSubmittedEvent({
      id: 'ts-1',
      label: 'Week 49',
      projectId: 'p-1',
      projectName: 'Apollo',
      approvers: ['pm-1'],
    });
    expect(reqWithScope.activity).toEqual({
      target: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      scope: { projectId: 'p-1', label: 'Apollo' },
    });
    expect(reqWithScope.approval).toEqual({
      intent: 'request',
      subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
      scope: { projectId: 'p-1', label: 'Apollo' },
      approvers: ['pm-1'],
    });

    const reqWithoutScope = new TimesheetSubmittedEvent({
      id: 'ts-2',
      label: 'Week 50',
      approvers: [],
    });
    expect(reqWithoutScope.approval).toEqual({
      intent: 'request',
      subject: { type: 'timesheet', id: 'ts-2', label: 'Week 50' },
      approvers: [],
    });

    const reassign = new ProjectManagerChangedEvent({
      id: 'p-1',
      label: 'Apollo',
      projectId: 'p-1',
      projectName: 'Apollo',
      approvers: ['pm-2'],
    });
    expect(reassign.approval).toEqual({
      intent: 'reassign',
      scope: { projectId: 'p-1', label: 'Apollo' },
      approvers: ['pm-2'],
    });

    const broken = new BrokenApprovalEvent({
      id: 'ts-3',
      label: 'Week 51',
      approvers: ['pm-1'],
    });
    expect(broken.approval).toBeUndefined();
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

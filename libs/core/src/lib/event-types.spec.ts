import {
  MAX_ACTIVITY_LABEL_LENGTH,
  MAX_APPROVAL_APPROVERS,
  findApprovalBlockIssues,
  isValidApprovalBlock,
  type ApprovalBlock,
} from '../index';

describe('ApprovalBlock validation', () => {
  const validRequest: ApprovalBlock = {
    intent: 'request',
    subject: { type: 'timesheet', id: 'ts-1', label: 'Week 49' },
    scope: { projectId: 'proj-1', label: 'Apollo' },
    approvers: ['user-1', 'user-2'],
  };

  const validReassign: ApprovalBlock = {
    intent: 'reassign',
    scope: { projectId: 'proj-1', label: 'Apollo' },
    approvers: ['user-3'],
  };

  it('exports MAX_APPROVAL_APPROVERS = 50', () => {
    expect(MAX_APPROVAL_APPROVERS).toBe(50);
  });

  it('accepts valid request blocks (with/without scope, empty approvers, max-length labels, 50 approvers)', () => {
    expect(findApprovalBlockIssues(validRequest)).toEqual([]);
    expect(isValidApprovalBlock(validRequest)).toBe(true);

    const noScope: ApprovalBlock = {
      intent: 'request',
      subject: {
        type: 'task',
        id: 't-1',
        label: 'A'.repeat(MAX_ACTIVITY_LABEL_LENGTH),
      },
      approvers: [],
    };
    expect(findApprovalBlockIssues(noScope)).toEqual([]);
    expect(isValidApprovalBlock(noScope)).toBe(true);

    const maxApprovers: ApprovalBlock = {
      intent: 'request',
      subject: { type: 'task', id: 't-2', label: 'Review' },
      scope: {
        projectId: 'p-1',
        label: 'B'.repeat(MAX_ACTIVITY_LABEL_LENGTH),
      },
      approvers: Array.from({ length: 50 }, (_, i) => `user-${i}`),
    };
    expect(findApprovalBlockIssues(maxApprovers)).toEqual([]);
    expect(isValidApprovalBlock(maxApprovers)).toBe(true);
  });

  it('accepts valid reassign blocks (including empty approvers and 50 approvers)', () => {
    expect(findApprovalBlockIssues(validReassign)).toEqual([]);
    expect(isValidApprovalBlock(validReassign)).toBe(true);

    const emptyApprovers: ApprovalBlock = {
      intent: 'reassign',
      scope: { projectId: 'proj-1', label: 'Apollo' },
      approvers: [],
    };
    expect(findApprovalBlockIssues(emptyApprovers)).toEqual([]);
    expect(isValidApprovalBlock(emptyApprovers)).toBe(true);
  });

  it.each([null, undefined, 'request', 42, [], true])(
    'rejects non-object value: %p',
    (bad) => {
      expect(findApprovalBlockIssues(bad)).toEqual(['approval']);
      expect(isValidApprovalBlock(bad)).toBe(false);
    },
  );

  it.each([undefined, '', 'approve', 'cancel', 123, null])(
    'rejects invalid intent: %p',
    (intent) => {
      expect(findApprovalBlockIssues({ ...validRequest, intent })).toEqual([
        'approval.intent',
      ]);
      expect(isValidApprovalBlock({ ...validRequest, intent })).toBe(false);
    },
  );

  it('rejects missing or invalid subject on request intent', () => {
    expect(
      findApprovalBlockIssues({ ...validRequest, subject: undefined }),
    ).toContain('approval.subject');
    expect(
      findApprovalBlockIssues({ ...validRequest, subject: null }),
    ).toContain('approval.subject');
    expect(
      findApprovalBlockIssues({ ...validRequest, subject: [] }),
    ).toContain('approval.subject');

    expect(
      findApprovalBlockIssues({
        ...validRequest,
        subject: { type: '', id: 'ts-1', label: 'ok' },
      }),
    ).toContain('approval.subject.type');
    expect(
      findApprovalBlockIssues({
        ...validRequest,
        subject: { type: 'timesheet', id: '   ', label: 'ok' },
      }),
    ).toContain('approval.subject.id');
    expect(
      findApprovalBlockIssues({
        ...validRequest,
        subject: { type: 'timesheet', id: 'ts-1', label: '' },
      }),
    ).toContain('approval.subject.label');
    expect(
      findApprovalBlockIssues({
        ...validRequest,
        subject: {
          type: 'timesheet',
          id: 'ts-1',
          label: 'x'.repeat(MAX_ACTIVITY_LABEL_LENGTH + 1),
        },
      }),
    ).toContain('approval.subject.label');
  });

  it('validates optional scope on request and requires scope on reassign', () => {
    // Request with bad scope
    expect(
      findApprovalBlockIssues({ ...validRequest, scope: null }),
    ).toContain('approval.scope');
    expect(
      findApprovalBlockIssues({
        ...validRequest,
        scope: { projectId: ' ', label: 'ok' },
      }),
    ).toContain('approval.scope.projectId');
    expect(
      findApprovalBlockIssues({
        ...validRequest,
        scope: { projectId: 'p-1', label: '' },
      }),
    ).toContain('approval.scope.label');
    expect(
      findApprovalBlockIssues({
        ...validRequest,
        scope: {
          projectId: 'p-1',
          label: 'y'.repeat(MAX_ACTIVITY_LABEL_LENGTH + 1),
        },
      }),
    ).toContain('approval.scope.label');

    // Reassign missing scope
    expect(
      findApprovalBlockIssues({ intent: 'reassign', approvers: ['u-1'] }),
    ).toContain('approval.scope');
    expect(
      findApprovalBlockIssues({
        intent: 'reassign',
        scope: null,
        approvers: ['u-1'],
      }),
    ).toContain('approval.scope');
    expect(
      findApprovalBlockIssues({
        intent: 'reassign',
        scope: { projectId: '', label: 'ok' },
        approvers: ['u-1'],
      }),
    ).toContain('approval.scope.projectId');
    expect(
      findApprovalBlockIssues({
        intent: 'reassign',
        scope: {
          projectId: 'p-1',
          label: 'z'.repeat(MAX_ACTIVITY_LABEL_LENGTH + 1),
        },
        approvers: ['u-1'],
      }),
    ).toContain('approval.scope.label');
  });

  it('rejects invalid approvers (non-array, >50, non-string/blank element, duplicates) on both intents', () => {
    const badApproverCases: unknown[] = [
      undefined,
      null,
      'user-1',
      {},
      [123],
      [''],
      ['   '],
      ['user-1', ''],
      ['user-1', 'user-1'],
      Array.from({ length: 51 }, (_, i) => `user-${i}`),
    ];

    for (const approvers of badApproverCases) {
      expect(findApprovalBlockIssues({ ...validRequest, approvers })).toContain(
        'approval.approvers',
      );
      expect(isValidApprovalBlock({ ...validRequest, approvers })).toBe(false);

      expect(
        findApprovalBlockIssues({ ...validReassign, approvers }),
      ).toContain('approval.approvers');
      expect(isValidApprovalBlock({ ...validReassign, approvers })).toBe(false);
    }
  });
});

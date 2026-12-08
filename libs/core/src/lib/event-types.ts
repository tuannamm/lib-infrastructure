export interface EventActor {
  type: 'user' | 'system';
  id: string;
}

export interface ActivityBlock {
  target: {
    type: string;
    id: string;
    label: string;
  };
  scope?: {
    projectId: string;
    label: string;
  };
}

export type ApprovalBlock =
  | {
      intent: 'request';
      subject: {
        type: string;
        id: string;
        label: string;
      };
      scope?: {
        projectId: string;
        label: string;
      };
      approvers: string[];
    }
  | {
      intent: 'reassign';
      scope: {
        projectId: string;
        label: string;
      };
      approvers: string[];
    };

export const MAX_ACTIVITY_LABEL_LENGTH = 200;
export const MAX_APPROVAL_APPROVERS = 50;

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function isNonEmptyString(value: unknown): value is string {
  return typeof value === 'string' && value.trim().length > 0;
}

export function isValidEventActor(value: unknown): value is EventActor {
  if (!isPlainRecord(value)) return false;
  return (
    (value.type === 'user' || value.type === 'system') &&
    isNonEmptyString(value.id)
  );
}

export function findActivityBlockIssues(value: unknown): string[] {
  if (!isPlainRecord(value)) {
    return ['activity'];
  }
  const issues: string[] = [];
  const target = value.target;
  if (!isPlainRecord(target)) {
    issues.push('activity.target');
  } else {
    if (!isNonEmptyString(target.type)) issues.push('activity.target.type');
    if (!isNonEmptyString(target.id)) issues.push('activity.target.id');
    if (
      !isNonEmptyString(target.label) ||
      target.label.length > MAX_ACTIVITY_LABEL_LENGTH
    ) {
      issues.push('activity.target.label');
    }
  }
  if (value.scope !== undefined) {
    const scope = value.scope;
    if (!isPlainRecord(scope)) {
      issues.push('activity.scope');
    } else {
      if (!isNonEmptyString(scope.projectId)) {
        issues.push('activity.scope.projectId');
      }
      if (
        !isNonEmptyString(scope.label) ||
        scope.label.length > MAX_ACTIVITY_LABEL_LENGTH
      ) {
        issues.push('activity.scope.label');
      }
    }
  }
  return issues;
}

export function isValidActivityBlock(value: unknown): value is ActivityBlock {
  return findActivityBlockIssues(value).length === 0;
}

function validateScopeIssues(
  scope: unknown,
  prefix: string,
  issues: string[],
): void {
  if (!isPlainRecord(scope)) {
    issues.push(`${prefix}.scope`);
    return;
  }
  if (!isNonEmptyString(scope.projectId)) {
    issues.push(`${prefix}.scope.projectId`);
  }
  if (
    !isNonEmptyString(scope.label) ||
    scope.label.length > MAX_ACTIVITY_LABEL_LENGTH
  ) {
    issues.push(`${prefix}.scope.label`);
  }
}

export function findApprovalBlockIssues(value: unknown): string[] {
  if (!isPlainRecord(value)) {
    return ['approval'];
  }
  const intent = value.intent;
  if (intent !== 'request' && intent !== 'reassign') {
    return ['approval.intent'];
  }

  const issues: string[] = [];
  if (intent === 'request') {
    const subject = value.subject;
    if (!isPlainRecord(subject)) {
      issues.push('approval.subject');
    } else {
      if (!isNonEmptyString(subject.type)) issues.push('approval.subject.type');
      if (!isNonEmptyString(subject.id)) issues.push('approval.subject.id');
      if (
        !isNonEmptyString(subject.label) ||
        subject.label.length > MAX_ACTIVITY_LABEL_LENGTH
      ) {
        issues.push('approval.subject.label');
      }
    }
    if (value.scope !== undefined) {
      validateScopeIssues(value.scope, 'approval', issues);
    }
  } else {
    validateScopeIssues(value.scope, 'approval', issues);
  }

  const approvers = value.approvers;
  if (
    !Array.isArray(approvers) ||
    approvers.length > MAX_APPROVAL_APPROVERS
  ) {
    issues.push('approval.approvers');
  } else {
    const seen = new Set<string>();
    for (const item of approvers) {
      if (!isNonEmptyString(item) || seen.has(item)) {
        issues.push('approval.approvers');
        break;
      }
      seen.add(item);
    }
  }

  return issues;
}

export function isValidApprovalBlock(value: unknown): value is ApprovalBlock {
  return findApprovalBlockIssues(value).length === 0;
}

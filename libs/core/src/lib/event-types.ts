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

export const MAX_ACTIVITY_LABEL_LENGTH = 200;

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

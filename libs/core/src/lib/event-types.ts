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
  detail?: {
    key: string;
    params: Record<string, string | number | boolean | null>;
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
  if (value.detail !== undefined) {
    const detail = value.detail;
    if (!isPlainRecord(detail)) issues.push('activity.detail');
    else {
      if (!isNonEmptyString(detail.key) || detail.key.length > 100)
        issues.push('activity.detail.key');
      if (
        !isPlainRecord(detail.params) ||
        Object.keys(detail.params).length > 20 ||
        Object.values(detail.params).some(
          (v) =>
            !(
              v === null ||
              typeof v === 'boolean' ||
              (typeof v === 'number' && Number.isFinite(v)) ||
              (typeof v === 'string' && v.length <= 200)
            ),
        )
      )
        issues.push('activity.detail.params');
    }
  }
  return issues;
}

export function isValidActivityBlock(value: unknown): value is ActivityBlock {
  return findActivityBlockIssues(value).length === 0;
}

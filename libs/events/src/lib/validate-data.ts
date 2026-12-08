import {
  instanceToPlain,
  plainToInstance,
  type ClassConstructor,
} from 'class-transformer';
import {
  getMetadataStorage,
  validateSync,
  type ValidationError,
} from 'class-validator';
import {
  findActivityBlockIssues,
  findApprovalBlockIssues,
  type ActivityBlock,
  type ApprovalBlock,
} from '@lib-infrastructure/core';
import { NonRetryableError } from '@lib-infrastructure/rabbitmq';
import { EventValidationError } from './errors';

function collectErrorFields(errors: ValidationError[], prefix = ''): string[] {
  return errors.flatMap((error) => {
    const path =
      error.property === undefined
        ? prefix
        : prefix
          ? `${prefix}.${error.property}`
          : error.property;
    return [
      ...(error.constraints ? [path] : []),
      ...collectErrorFields(error.children ?? [], path),
    ];
  });
}

export function validateEventData<TData extends object>(
  eventName: string,
  dtoClass: ClassConstructor<TData>,
  data: unknown,
): Record<string, unknown> {
  if (!data || typeof data !== 'object' || Array.isArray(data)) {
    throw new EventValidationError(
      eventName,
      ['data'],
      'event data must be a plain object',
    );
  }

  const instance = plainToInstance(dtoClass, data);
  const metadata = getMetadataStorage().getTargetValidationMetadatas(
    dtoClass,
    '',
    false,
    false,
  );
  const hasValidators = metadata.length > 0;

  const errors = validateSync(
    instance as object,
    hasValidators
      ? {
          whitelist: true,
          forbidNonWhitelisted: true,
          forbidUnknownValues: true,
        }
      : {
          forbidUnknownValues: false,
        },
  );

  if (errors.length > 0) {
    const fields = collectErrorFields(errors).filter(Boolean);
    throw new EventValidationError(
      eventName,
      fields.length > 0 ? fields : ['data'],
    );
  }

  const plain = instanceToPlain(instance);
  return JSON.parse(JSON.stringify(plain)) as Record<string, unknown>;
}

export function validateActivityBlock(
  eventName: string,
  activity: unknown,
): ActivityBlock {
  const issues = findActivityBlockIssues(activity);
  if (issues.length > 0) {
    throw new EventValidationError(eventName, issues);
  }
  const valid = activity as ActivityBlock;
  return {
    target: {
      type: valid.target.type,
      id: valid.target.id,
      label: valid.target.label,
    },
    ...(valid.scope !== undefined
      ? {
          scope: {
            projectId: valid.scope.projectId,
            label: valid.scope.label,
          },
        }
      : {}),
  };
}

export function cloneApprovalBlock(valid: ApprovalBlock): ApprovalBlock {
  if (valid.intent === 'request') {
    return {
      intent: 'request',
      subject: {
        type: valid.subject.type,
        id: valid.subject.id,
        label: valid.subject.label,
      },
      ...(valid.scope !== undefined
        ? {
            scope: {
              projectId: valid.scope.projectId,
              label: valid.scope.label,
            },
          }
        : {}),
      approvers: [...valid.approvers],
    };
  }
  return {
    intent: 'reassign',
    scope: {
      projectId: valid.scope.projectId,
      label: valid.scope.label,
    },
    approvers: [...valid.approvers],
  };
}

export function validateApprovalBlock(
  eventName: string,
  approval: unknown,
): ApprovalBlock {
  const issues = findApprovalBlockIssues(approval);
  if (issues.length > 0) {
    throw new EventValidationError(eventName, issues);
  }
  return cloneApprovalBlock(approval as ApprovalBlock);
}

/**
 * Validates incoming event payload data against a consumer-owned DTO class.
 * Strips extra publisher fields (`whitelist: true`) without forbidding them
 * (`forbidNonWhitelisted: false`) and returns the validated DTO instance.
 * Throws `NonRetryableError('invalid-data')` on validation failure.
 */
export function validateConsumedEventData<TData extends object>(
  dtoClass: ClassConstructor<TData>,
  data: unknown,
): TData {
  if (!data || typeof data !== 'object' || Array.isArray(data)) {
    throw new NonRetryableError('invalid-data');
  }

  const instance = plainToInstance(dtoClass, data);
  const metadata = getMetadataStorage().getTargetValidationMetadatas(
    dtoClass,
    '',
    false,
    false,
  );
  const hasValidators = metadata.length > 0;

  const errors = validateSync(
    instance as object,
    hasValidators
      ? {
          whitelist: true,
          forbidNonWhitelisted: false,
          forbidUnknownValues: true,
        }
      : {
          forbidUnknownValues: false,
        },
  );

  if (errors.length > 0) {
    throw new NonRetryableError('invalid-data');
  }

  return instance;
}

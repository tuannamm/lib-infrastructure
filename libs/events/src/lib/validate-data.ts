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

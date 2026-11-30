import { Transform } from 'class-transformer';
import {
  ValidateIf,
  IsDefined,
  registerDecorator,
  type ValidationOptions,
} from 'class-validator';
export function IsNonBlank(options?: ValidationOptions): PropertyDecorator {
  return (target, property) =>
    registerDecorator({
      name: 'isNonBlank',
      target: target.constructor,
      propertyName: String(property),
      options,
      validator: {
        validate: (v: unknown) => typeof v === 'string' && v.trim().length > 0,
      },
    });
}
export function OptionalField(): PropertyDecorator {
  return (target, property) => {
    IsDefined()(target, property);
    ValidateIf((object: object) =>
      Object.prototype.hasOwnProperty.call(object, property),
    )(target, property);
  };
}
export function IsIsoDate(options?: ValidationOptions): PropertyDecorator {
  return (target, property) =>
    registerDecorator({
      name: 'isIsoDate',
      target: target.constructor,
      propertyName: String(property),
      options,
      validator: {
        validate: (v: unknown) => {
          if (typeof v !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(v))
            return false;
          const date = new Date(`${v}T00:00:00.000Z`);
          return (
            !Number.isNaN(date.valueOf()) &&
            date.toISOString().slice(0, 10) === v
          );
        },
      },
    });
}
export function IsUuidV4(options?: ValidationOptions): PropertyDecorator {
  return (target, property) =>
    registerDecorator({
      name: 'isUuidV4',
      target: target.constructor,
      propertyName: String(property),
      options,
      validator: {
        validate: (v: unknown) =>
          typeof v === 'string' &&
          /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(
            v,
          ),
      },
    });
}
export function ToInt(): PropertyDecorator {
  return Transform(({ value }: { value: unknown }) =>
    typeof value === 'string' &&
    /^-?\d+$/.test(value) &&
    Number.isSafeInteger(Number(value))
      ? Number(value)
      : value,
  );
}
export function ToArray(): PropertyDecorator {
  return Transform(({ value }: { value: unknown }) =>
    typeof value === 'string' ? [value] : value,
  );
}
export const REQUIRED_KEYS = Symbol('gateway:required-keys');
export function RequireAtLeastOne(...keys: string[]): ClassDecorator {
  return (target) => {
    Reflect.defineMetadata(REQUIRED_KEYS, keys, target);
  };
}

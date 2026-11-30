import { plainToInstance, type ClassConstructor } from 'class-transformer';
import {
  getMetadataStorage,
  validateSync,
  type ValidationError,
} from 'class-validator';
import { RESERVED_KEYS } from './contract';
import { unsafeFields } from './unsafe-fields';
import { invalidFields } from './errors';
import { REQUIRED_KEYS } from './validators';
const reserved = new Set<string>(RESERVED_KEYS);
const checkedDtos = new WeakSet<object>();
export function assertDtoKeys(dto: ClassConstructor<object>): void {
  if (checkedDtos.has(dto)) return;
  const metadata = getMetadataStorage().getTargetValidationMetadatas(
    dto,
    '',
    false,
    false,
  );
  const keys = new Set([
    ...metadata.map((item) => item.propertyName),
    ...Object.keys(new dto()),
  ]);
  const bad = [...keys].filter((key) => reserved.has(key));
  if (bad.length)
    throw new Error(
      `DTO ${dto.name} declares reserved keys: ${bad.sort().join(', ')}`,
    );
  checkedDtos.add(dto);
}
function fields(errors: ValidationError[], prefix = ''): string[] {
  return errors.flatMap((error) => {
    const path =
      error.property === undefined
        ? prefix
        : prefix
          ? `${prefix}.${error.property}`
          : error.property;
    return [
      ...(error.constraints ? [path] : []),
      ...fields(error.children ?? [], path),
    ];
  });
}
function definedInput(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(definedInput);
  if (!value || typeof value !== 'object') return value;
  return Object.fromEntries(
    Object.entries(value)
      .filter(([, v]) => v !== undefined)
      .map(([k, v]) => [k, definedInput(v)]),
  );
}
function stripUndefined(value: unknown): void {
  if (Array.isArray(value)) {
    value.forEach(stripUndefined);
    return;
  }
  if (!value || typeof value !== 'object') return;
  for (const key of Object.keys(value)) {
    const obj = value as Record<string, unknown>;
    if (obj[key] === undefined) delete obj[key];
    else stripUndefined(obj[key]);
  }
}
export function parseGatewayInput<T extends object>(
  dto: ClassConstructor<T>,
  data: unknown,
): T {
  assertDtoKeys(dto);
  if (!data || typeof data !== 'object' || Array.isArray(data))
    throw invalidFields(['data']);
  const unsafe = unsafeFields(data);
  if (unsafe.length) throw invalidFields(unsafe);
  const input: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(data))
    if (!reserved.has(key) && value !== undefined)
      input[key] = definedInput(value);
  const instance = plainToInstance(dto, input);
  stripUndefined(instance);
  const required: string[] | undefined = Reflect.getMetadata(
    REQUIRED_KEYS,
    dto,
  );
  if (
    required &&
    !required.some((key) => Object.prototype.hasOwnProperty.call(input, key))
  )
    throw invalidFields(required, 'At least one field is required');
  const errors = validateSync(instance, {
    whitelist: true,
    forbidNonWhitelisted: true,
    forbidUnknownValues: true,
  });
  if (errors.length) {
    const paths = fields(errors).filter(Boolean);
    throw invalidFields(paths.length ? paths : Object.keys(input));
  }
  stripUndefined(instance);
  return instance;
}

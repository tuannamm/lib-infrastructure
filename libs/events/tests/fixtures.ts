import { randomUUID } from 'node:crypto';
import { IsISO8601, IsInt, IsString, IsUUID, Min } from 'class-validator';

export const DEFAULT_SERVICE_NAME = 'w-resource-management';
export const DEFAULT_EXCHANGE = 'pm.events';
export const OUTBOX_COLLECTION = 'event_outbox';
export const SEVEN_DAYS_SECONDS = 7 * 24 * 60 * 60;

export const UUID_V4_RE =
  /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;
export const ISO_UTC_MS_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z$/;
export const ROUTING_KEY_SEGMENT_RE = /^[a-z][a-z0-9_]*$/;

export class TaskCompletedData {
  @IsUUID('4')
  taskId!: string;

  @IsUUID('4')
  projectId!: string;

  @IsUUID('4')
  completedBy!: string;

  @IsISO8601({ strict: true })
  completedAt!: string;
}

export class TaskCompletedV2Data {
  @IsUUID('4')
  taskId!: string;

  @IsUUID('4')
  projectId!: string;

  @IsUUID('4')
  completedBy!: string;

  @IsISO8601({ strict: true })
  completedAt!: string;

  @IsInt()
  @Min(0)
  loggedMinutes!: number;
}

export class TimeEntrySubmittedData {
  @IsUUID('4')
  entryId!: string;

  @IsString()
  status!: string;
}

export class LocalOnlyEvent {
  constructor(public readonly payload: { note: string }) {}
}

export function makeTaskCompletedData(
  overrides: Partial<TaskCompletedData> = {},
): TaskCompletedData {
  return {
    taskId: randomUUID(),
    projectId: randomUUID(),
    completedBy: randomUUID(),
    completedAt: new Date().toISOString(),
    ...overrides,
  };
}

export function makeTaskCompletedV2Data(
  overrides: Partial<TaskCompletedV2Data> = {},
): TaskCompletedV2Data {
  return {
    ...makeTaskCompletedData(),
    loggedMinutes: 45,
    ...overrides,
  };
}

export function makeTimeEntrySubmittedData(
  overrides: Partial<TimeEntrySubmittedData> = {},
): TimeEntrySubmittedData {
  return {
    entryId: randomUUID(),
    status: 'submitted',
    ...overrides,
  };
}

export const delay = (ms: number): Promise<void> =>
  new Promise((resolve) => setTimeout(resolve, ms));

/** Keep cloned objects in the current JS/Jest realm (native structuredClone uses host prototypes). */
export function clonePlain<T>(value: T): T {
  if (value instanceof Date) return new Date(value.getTime()) as T;
  if (Array.isArray(value)) return value.map(clonePlain) as T;
  if (value && typeof value === 'object') {
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => [k, clonePlain(v)]),
    ) as T;
  }
  return value;
}

export async function until<T>(
  predicate: () => T | Promise<T>,
  timeoutMs = 10_000,
  pollMs = 20,
  label = 'Condition not reached before deadline',
): Promise<Exclude<T, false | null | undefined>> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const value = await predicate();
    if (value) return value as Exclude<T, false | null | undefined>;
    await delay(pollMs);
  }
  throw new Error(`${label} (timeout ${timeoutMs}ms)`);
}

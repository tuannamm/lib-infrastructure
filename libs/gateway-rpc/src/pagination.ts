import {
  IsIn,
  IsInt,
  IsString,
  Length,
  Matches,
  Max,
  Min,
  registerDecorator,
  type ValidationArguments,
} from 'class-validator';
import {
  BASE64URL_RE,
  defineListSpec,
  type ListSpec,
  type PageRequest,
  type SortOrder,
} from '@lib-infrastructure/pagination';
import { IsUuidV4, OptionalField, ToInt } from './validators';

const ORDERS: readonly SortOrder[] = ['asc', 'desc'];

function ExclusiveWith(other: string): PropertyDecorator {
  return (target, property) =>
    registerDecorator({
      name: 'exclusiveWith',
      target: target.constructor,
      propertyName: String(property),
      constraints: [other],
      validator: {
        validate: (_value: unknown, args?: ValidationArguments) => {
          const obj = args?.object as Record<string, unknown> | undefined;
          if (!obj) return true;
          return obj[other] === undefined;
        },
        defaultMessage: () =>
          `${String(property)} and ${other} cannot be specified together`,
      },
    });
}

export function PageQuery(options: {
  defaultLimit: number;
  maxLimit: number;
}): new () => { page: number; limit: number } {
  if (
    !Number.isInteger(options.defaultLimit) ||
    !Number.isInteger(options.maxLimit) ||
    options.defaultLimit < 1 ||
    options.maxLimit < options.defaultLimit
  )
    throw new Error('Invalid PageQuery limits');
  class Page {
    @ToInt() @IsInt() @Min(1) page = 1;
    @ToInt() @IsInt() @Min(1) @Max(options.maxLimit) limit =
      options.defaultLimit;
  }
  return Page;
}

export interface CursorPageQueryDto extends PageRequest {
  sort: string;
  order: SortOrder;
  limit: number;
  cursor?: string;
  anchor?: string;
}

export function CursorPageQuery(spec: ListSpec<any, any>): new () => {
  sort: string;
  order: 'asc' | 'desc';
  limit: number;
  cursor?: string;
  anchor?: string;
} {
  // Re-validate through defineListSpec so raw/unvalidated specs (including nullable or missing maxLength) fail immediately.
  const validated = defineListSpec(spec);
  const sortKeys = Object.keys(validated.sortable);
  const defaultLimit = validated.limit.default;
  const maxLimit = validated.limit.max;
  const maxCursorLength = validated.maxCursorLength;

  class CursorPage implements CursorPageQueryDto {
    @OptionalField()
    @IsString()
    @IsIn(sortKeys)
    sort: string = validated.defaultSort.by;

    @OptionalField()
    @IsIn(ORDERS)
    order: SortOrder = validated.defaultSort.order;

    @ToInt()
    @IsInt()
    @Min(1)
    @Max(maxLimit)
    limit: number = defaultLimit;

    @OptionalField()
    @IsString()
    @Length(1, maxCursorLength)
    @Matches(BASE64URL_RE)
    @ExclusiveWith('anchor')
    declare cursor?: string;

    @OptionalField()
    @IsUuidV4()
    @ExclusiveWith('cursor')
    declare anchor?: string;
  }

  return CursorPage;
}

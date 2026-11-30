import { IsInt, Max, Min } from 'class-validator';
import { ToInt } from './validators';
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

export type SortOrder = 'asc' | 'desc';
export type CursorDirection = 'after' | 'before';
export type SortFieldType = 'string' | 'number' | 'date';
export type SortFieldValue = string | number | Date;

export interface CollationSpec {
  readonly locale: string;
  readonly strength?: 1 | 2 | 3 | 4 | 5;
  readonly caseLevel?: boolean;
  readonly caseFirst?: 'upper' | 'lower' | 'off';
  readonly numericOrdering?: boolean;
  readonly alternate?: 'non-ignorable' | 'shifted';
  readonly maxVariable?: 'punct' | 'space';
  readonly backwards?: boolean;
}

export interface SortableColumn {
  readonly field: string;
  readonly type: SortFieldType;
  /** Required positive integer (in characters) when `type === 'string'`; forbidden for non-string columns. */
  readonly maxLength?: number;
  readonly nullable?: boolean;
  readonly collation?: CollationSpec;
}

export interface ListSpecConfig<
  TSortable extends Record<string, SortableColumn> = Record<
    string,
    SortableColumn
  >,
  TFilterKey extends string = string,
> {
  /** Optional list identity bound into every cursor payload (`l`) to prevent cross-list cursor replay. */
  readonly name?: string;
  readonly sortable: TSortable;
  readonly defaultSort: {
    readonly by: keyof TSortable & string;
    readonly order: SortOrder;
  };
  readonly limit: {
    readonly default: number;
    readonly max: number;
  };
  readonly filters?: readonly TFilterKey[];
  readonly indexedShapes?: readonly (readonly TFilterKey[])[];
}

export interface ListSpec<
  TSortable extends Record<string, SortableColumn> = Record<
    string,
    SortableColumn
  >,
  TFilterKey extends string = string,
> {
  /** Optional list identity bound into every cursor payload (`l`) to prevent cross-list cursor replay. */
  readonly name?: string;
  readonly sortable: Readonly<TSortable>;
  readonly defaultSort: Readonly<{
    by: keyof TSortable & string;
    order: SortOrder;
  }>;
  readonly limit: Readonly<{
    default: number;
    max: number;
  }>;
  readonly filters: readonly TFilterKey[];
  readonly indexedShapes: readonly (readonly TFilterKey[])[];
  /** Worst-case encoded base64url cursor length computed from this spec (<= ABSOLUTE_MAX_CURSOR_LENGTH). */
  readonly maxCursorLength: number;
}

export type PageRequest = {
  sort?: string;
  order?: SortOrder;
  limit?: number;
  cursor?: string;
  anchor?: string;
};

export type PageInfo = {
  limit: number;
  hasNext: boolean;
  hasPrev: boolean;
  nextCursor: string | null;
  prevCursor: string | null;
};

export type Page<T> = {
  items: T[];
  pageInfo: PageInfo;
};

export interface ResolvedPageRequest {
  readonly sortKey: string;
  readonly column: SortableColumn;
  readonly order: SortOrder;
  readonly limit: number;
  readonly cursor?: string;
  readonly anchor?: string;
}

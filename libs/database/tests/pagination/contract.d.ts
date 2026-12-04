import type {
  ListSpec,
  Page,
  PageRequest,
  PaginationErrorReason,
} from '@lib-infrastructure/pagination';

export type { Page, PageRequest };
export type Reason = PaginationErrorReason;
export type Doc = {
  _id: string;
  number: number;
  createdAt: Date;
  title: string;
  tenant: string;
  deletedAt: null | Date;
  status: string;
};
export type Spec = ListSpec;
export type Args = {
  spec: Spec;
  request: PageRequest;
  baseScope: Record<string, unknown>;
  filter: Record<string, unknown>;
};
export type Adapter = {
  paginate: (args: Args) => Promise<Page<Doc>>;
  defineSpec: (spec: any) => Spec;
  PaginationError: new (...args: any[]) => Error;
  seed: (docs: Doc[]) => Promise<void>;
  insert: (docs: Doc[]) => Promise<void>;
  remove: (ids: string[]) => Promise<void>;
  close: () => Promise<void>;
};

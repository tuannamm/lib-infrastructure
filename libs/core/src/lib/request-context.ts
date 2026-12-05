import { AsyncLocalStorage } from 'node:async_hooks';

export interface RequestContextData {
  readonly requestId?: string;
  readonly causationId?: string;
}

const storage = new AsyncLocalStorage<RequestContextData>();

export class RequestContext {
  static run<T>(
    ctx: { requestId?: string; causationId?: string },
    fn: () => T,
  ): T {
    const snapshot: RequestContextData = Object.freeze({ ...ctx });
    return storage.run(snapshot, fn);
  }

  static current(): { requestId?: string; causationId?: string } | undefined {
    return storage.getStore();
  }
}

import { AsyncLocalStorage } from 'node:async_hooks';
import type { EventActor } from './event-types';

export interface RequestContextData {
  readonly requestId?: string;
  readonly causationId?: string;
  readonly actor?: EventActor;
}

const storage = new AsyncLocalStorage<RequestContextData>();

export class RequestContext {
  static run<T>(
    ctx: { requestId?: string; causationId?: string; actor?: EventActor },
    fn: () => T,
  ): T {
    const snapshot: RequestContextData = Object.freeze({
      ...ctx,
      ...(ctx.actor !== undefined
        ? { actor: Object.freeze({ ...ctx.actor }) }
        : {}),
    });
    return storage.run(snapshot, fn);
  }

  static current(): RequestContextData | undefined {
    return storage.getStore();
  }
}

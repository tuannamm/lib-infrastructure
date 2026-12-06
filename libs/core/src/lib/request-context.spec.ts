import { RequestContext } from '../index';

describe('RequestContext', () => {
  it('returns undefined outside run()', () => {
    expect(RequestContext.current()).toBeUndefined();
  });

  it('provides requestId and causationId synchronously inside run() and restores outside', () => {
    const result = RequestContext.run(
      { requestId: 'req-1', causationId: 'evt-1' },
      () => {
        expect(RequestContext.current()).toEqual({
          requestId: 'req-1',
          causationId: 'evt-1',
        });
        return 'ok';
      },
    );

    expect(result).toBe('ok');
    expect(RequestContext.current()).toBeUndefined();
  });

  it('propagates across async boundaries and isolates concurrent runs', async () => {
    const seen = await Promise.all([
      RequestContext.run({ requestId: 'req-a' }, async () => {
        await new Promise((resolve) => setTimeout(resolve, 15));
        const afterTimer = RequestContext.current();
        await Promise.resolve();
        const afterMicrotask = RequestContext.current();
        return { afterTimer, afterMicrotask };
      }),
      RequestContext.run(
        { requestId: 'req-b', causationId: 'evt-b' },
        async () => {
          await new Promise((resolve) => setTimeout(resolve, 5));
          return {
            afterTimer: RequestContext.current(),
            afterMicrotask: RequestContext.current(),
          };
        },
      ),
    ]);

    expect(seen[0]).toEqual({
      afterTimer: { requestId: 'req-a' },
      afterMicrotask: { requestId: 'req-a' },
    });
    expect(seen[1]).toEqual({
      afterTimer: { requestId: 'req-b', causationId: 'evt-b' },
      afterMicrotask: { requestId: 'req-b', causationId: 'evt-b' },
    });
    expect(RequestContext.current()).toBeUndefined();
  });

  it('supports nested run() scopes and restores the outer context', () => {
    RequestContext.run({ requestId: 'outer-req' }, () => {
      expect(RequestContext.current()).toEqual({ requestId: 'outer-req' });

      const inner = RequestContext.run(
        { requestId: 'inner-req', causationId: 'cause-1' },
        () => {
          expect(RequestContext.current()).toEqual({
            requestId: 'inner-req',
            causationId: 'cause-1',
          });
          return 42;
        },
      );

      expect(inner).toBe(42);
      expect(RequestContext.current()).toEqual({ requestId: 'outer-req' });
    });

    expect(RequestContext.current()).toBeUndefined();
  });

  it('restores context when fn throws synchronously or rejects asynchronously', async () => {
    expect(() =>
      RequestContext.run({ requestId: 'boom-sync' }, () => {
        throw new Error('sync failure');
      }),
    ).toThrow('sync failure');
    expect(RequestContext.current()).toBeUndefined();

    await expect(
      RequestContext.run({ requestId: 'boom-async' }, async () => {
        await Promise.resolve();
        throw new Error('async failure');
      }),
    ).rejects.toThrow('async failure');
    expect(RequestContext.current()).toBeUndefined();
  });

  it('does not allow caller object mutations to alter the stored context', () => {
    const input: {
      requestId?: string;
      causationId?: string;
      actor?: { type: 'user' | 'system'; id: string };
    } = {
      requestId: 'req-immutable',
      actor: { type: 'user', id: 'user-1' },
    };
    RequestContext.run(input, () => {
      input.requestId = 'mutated';
      input.actor!.id = 'mutated-user';
      const current = RequestContext.current();
      expect(current).toEqual({
        requestId: 'req-immutable',
        actor: { type: 'user', id: 'user-1' },
      });
      expect(Object.isFrozen(current)).toBe(true);
      expect(Object.isFrozen(current?.actor)).toBe(true);
    });
  });

  it('propagates actor through nested and concurrent async runs and restores outer actor', async () => {
    const results = await Promise.all([
      RequestContext.run(
        { requestId: 'r-1', actor: { type: 'user', id: 'u-1' } },
        async () => {
          await new Promise((resolve) => setTimeout(resolve, 10));
          const outer = RequestContext.current();
          const inner = RequestContext.run(
            { requestId: 'r-1-sub', actor: { type: 'system', id: 'w-jobs' } },
            () => RequestContext.current(),
          );
          return { outer, inner, restored: RequestContext.current() };
        },
      ),
      RequestContext.run(
        { requestId: 'r-2', actor: { type: 'system', id: 'w-sync' } },
        async () => {
          await new Promise((resolve) => setTimeout(resolve, 5));
          return RequestContext.current();
        },
      ),
    ]);

    expect(results[0]).toEqual({
      outer: { requestId: 'r-1', actor: { type: 'user', id: 'u-1' } },
      inner: { requestId: 'r-1-sub', actor: { type: 'system', id: 'w-jobs' } },
      restored: { requestId: 'r-1', actor: { type: 'user', id: 'u-1' } },
    });
    expect(results[1]).toEqual({
      requestId: 'r-2',
      actor: { type: 'system', id: 'w-sync' },
    });
    expect(RequestContext.current()).toBeUndefined();
  });
});

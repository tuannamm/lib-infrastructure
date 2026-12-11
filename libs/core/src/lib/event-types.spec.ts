import { findActivityBlockIssues } from './event-types';

describe('activity detail validation', () => {
  const target = { type: 'task', id: '1', label: 'Task' };
  it('accepts primitive detail and rejects oversized or non-primitive values', () => {
    expect(
      findActivityBlockIssues({
        target,
        detail: {
          key: 'task.updated',
          params: { count: 5, name: 'A', active: true, previous: null },
        },
      }),
    ).toEqual([]);
    expect(
      findActivityBlockIssues({
        target,
        detail: { key: 'x'.repeat(101), params: { name: 'x'.repeat(201) } },
      }),
    ).toEqual(['activity.detail.key', 'activity.detail.params']);
    expect(
      findActivityBlockIssues({
        target,
        detail: { key: 'x', params: { nested: {} } },
      }),
    ).toEqual(['activity.detail.params']);
    expect(
      findActivityBlockIssues({
        target,
        detail: {
          key: 'x',
          params: Object.fromEntries(
            Array.from({ length: 21 }, (_, i) => [String(i), i]),
          ),
        },
      }),
    ).toEqual(['activity.detail.params']);
  });
});

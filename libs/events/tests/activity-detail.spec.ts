import { validateActivityBlock } from '../src/lib/validate-data';

it('preserves generic detail when preparing an activity for the outbox', () => {
  const detail = { key: 'task.updated', params: { title: 'Task', minutes: 45 } };
  expect(validateActivityBlock('task.updated', { target: { type: 'task', id: 't', label: 'Task' }, detail }).detail).toEqual(detail);
});

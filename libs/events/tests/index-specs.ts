import type { TestIndexSpec } from '@lib-infrastructure/jest-preset/test-infra';

/** Outbox indexes the relay's FIFO queries rely on; services no longer create them. */
export const OUTBOX_TEST_INDEXES: readonly TestIndexSpec[] = [
  {
    collection: 'event_outbox',
    keys: { source: 1, status: 1, createdAt: 1, seq: 1, _id: 1 },
    options: { name: 'event_outbox_source_status_fifo' },
  },
  {
    collection: 'event_outbox',
    keys: { source: 1, destination: 1, status: 1, createdAt: 1, seq: 1, _id: 1 },
    options: { name: 'event_outbox_source_destination_status_fifo' },
  },
  {
    collection: 'event_outbox',
    keys: { source: 1, kind: 1, destination: 1, status: 1, createdAt: 1, seq: 1, _id: 1 },
    options: { name: 'event_outbox_source_kind_destination_status_fifo' },
  },
];

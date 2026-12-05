import { registerEventPublishConformance } from './conformance';
import { createRealAdapter } from './real-adapter';

registerEventPublishConformance(
  'Real @lib-infrastructure/events conformance',
  createRealAdapter,
);

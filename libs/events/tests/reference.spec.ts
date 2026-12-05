import type { EventMutant } from './contract';
import { registerEventPublishConformance } from './conformance';
import { createReferenceAdapter } from './reference';

const mutant = process.env.EVENTS_MUTANT as EventMutant | undefined;

registerEventPublishConformance(
  mutant ? `EventPublish reference (${mutant})` : 'EventPublish reference conformance',
  async () => createReferenceAdapter(mutant),
);

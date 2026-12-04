const { registerConformance } = require('./conformance.cjs');
const { createReference } = require('./reference.cjs');
registerConformance(process.env.PAGINATION_MUTANT || 'reference', async () => createReference(process.env.PAGINATION_MUTANT));

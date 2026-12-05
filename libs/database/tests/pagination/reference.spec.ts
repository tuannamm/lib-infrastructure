const { registerConformance } = require('./conformance');
const { createReference } = require('./reference');
registerConformance(process.env.PAGINATION_MUTANT || 'reference', async () => createReference(process.env.PAGINATION_MUTANT));

const { registerConformance } = require('./conformance.cjs');
const { createMongoAdapter } = require('./mongo-adapter.cjs');
registerConformance('Mongo paginate conformance', createMongoAdapter);

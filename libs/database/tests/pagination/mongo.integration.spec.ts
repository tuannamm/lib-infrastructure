const { registerConformance } = require('./conformance');
const { createMongoAdapter } = require('./mongo-adapter');
registerConformance('Mongo paginate conformance', createMongoAdapter);

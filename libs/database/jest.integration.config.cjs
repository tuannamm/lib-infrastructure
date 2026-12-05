const base = require('./jest.config.cjs');
module.exports = { ...base, testMatch: ['<rootDir>/**/*.integration.spec.ts'], testPathIgnorePatterns: ['/node_modules/', '/dist/'], globalSetup: '<rootDir>/tests/start-mongo.cjs', globalTeardown: '<rootDir>/tests/stop-mongo.cjs' };

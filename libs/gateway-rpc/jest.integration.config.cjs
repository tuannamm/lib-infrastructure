const base = require('./jest.config.cjs');
module.exports = { ...base, passWithNoTests: true, testMatch: ['<rootDir>/**/*.integration.spec.ts'], testPathIgnorePatterns: ['/node_modules/', '/dist/'] };

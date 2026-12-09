const { baseConfig } = require('./src/index.cjs');
module.exports = { ...baseConfig, rootDir: __dirname,
  testMatch: ['<rootDir>/tests/**/*.shared.spec.ts'],
  testPathIgnorePatterns: ['/node_modules/', '/dist/'] };

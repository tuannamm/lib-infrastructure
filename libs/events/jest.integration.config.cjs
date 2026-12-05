const { baseConfig } = require('@lib-infrastructure/jest-preset');
module.exports = {
  ...baseConfig,
  rootDir: __dirname,
  testMatch: ['<rootDir>/**/*.integration.spec.ts'],
  testPathIgnorePatterns: ['/node_modules/', '/dist/'],
};

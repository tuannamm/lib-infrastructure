const { baseConfig } = require('./src/index.cjs');
module.exports = { ...baseConfig, rootDir: __dirname,
  testPathIgnorePatterns: [...baseConfig.testPathIgnorePatterns, '[.]shared[.]spec[.]ts$'] };

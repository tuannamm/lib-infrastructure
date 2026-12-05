const { readdirSync, readFileSync } = require('node:fs');
const { resolve, join } = require('node:path');
const { pathsToModuleNameMapper } = require('ts-jest');
const { loadConfig } = require('tsconfig-paths');

/** Resolve tsconfig extends/baseUrl/paths without assuming a node_modules layout. */
function tsconfigPathsModuleNameMapper(tsconfigFile) {
  const config = loadConfig(tsconfigFile);
  if (config.resultType === 'failed') throw new Error(config.message);
  return pathsToModuleNameMapper(config.paths, { prefix: `${config.absoluteBaseUrl}/` });
}

/** Honor each infrastructure package's source export, including subpath exports. */
function sourceModuleNameMapper() {
  const libs = resolve(__dirname, '../..');
  const mapper = {};
  for (const entry of readdirSync(libs, { withFileTypes: true })) {
    if (!entry.isDirectory()) continue;
    const directory = join(libs, entry.name);
    let pkg;
    try { pkg = JSON.parse(readFileSync(join(directory, 'package.json'), 'utf8')); }
    catch (error) { if (error.code === 'ENOENT') continue; throw error; }
    for (const [subpath, conditions] of Object.entries(pkg.exports || {})) {
      const source = conditions && conditions['@org/source'];
      if (!source) continue;
      const name = pkg.name + (subpath === '.' ? '' : subpath.slice(1));
      mapper[`^${name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`] = resolve(directory, source);
    }
  }
  return mapper;
}

const baseConfig = {
  testEnvironment: 'node',
  clearMocks: true,
  restoreMocks: true,
  moduleFileExtensions: ['ts', 'tsx', 'js', 'cjs', 'mjs', 'json', 'node'],
  testMatch: ['<rootDir>/**/*.spec.ts'],
  testPathIgnorePatterns: ['/node_modules/', '/dist/', '\\.integration\\.spec\\.ts$', '\\.e2e\\.spec\\.ts$'],
  transform: {
    '^.+\\.tsx?$': [require.resolve('ts-jest'), {
      tsconfig: {
        target: 'ES2022', module: 'CommonJS', moduleResolution: 'Node',
        resolvePackageJsonExports: false,
        esModuleInterop: true, experimentalDecorators: true, emitDecoratorMetadata: true,
        isolatedModules: true, strict: false, ignoreDeprecations: '6.0',
      },
    }],
  },
  moduleNameMapper: sourceModuleNameMapper(),
  collectCoverageFrom: ['<rootDir>/src/**/*.ts', '!<rootDir>/src/**/*.spec.ts', '!<rootDir>/src/**/*.d.ts'],
  coverageDirectory: '<rootDir>/coverage',
  coverageReporters: ['text', 'lcov', 'json-summary'],
};
module.exports = { baseConfig, tsconfigPathsModuleNameMapper, sourceModuleNameMapper };

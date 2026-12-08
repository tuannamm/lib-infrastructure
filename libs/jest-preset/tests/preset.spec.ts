const { baseConfig, sourceModuleNameMapper } = require('../src/index.cjs');
it('uses ts-jest, node, isolated mocks and source package exports', () => {
  expect(baseConfig.testEnvironment).toBe('node');
  expect(baseConfig.clearMocks).toBe(true);
  expect(baseConfig.restoreMocks).toBe(true);
  expect(Object.values(sourceModuleNameMapper())).toContain(require('node:path').resolve(__dirname, '../../pagination/src/index.ts'));
});

it('resolves inherited tsconfig aliases against their declaring baseUrl', () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const directory = fs.mkdtempSync(path.join(require('node:os').tmpdir(), 'jest-preset-paths-'));
  try {
    fs.writeFileSync(path.join(directory, 'base.json'), JSON.stringify({ compilerOptions: { baseUrl: '.', paths: { '@sample/*': ['src/*'] } } }));
    fs.writeFileSync(path.join(directory, 'tsconfig.json'), JSON.stringify({ extends: './base.json' }));
    const { tsconfigPathsModuleNameMapper } = require('../src/index.cjs');
    expect(tsconfigPathsModuleNameMapper(path.join(directory, 'tsconfig.json'))).toEqual({ '^@sample/(.*)$': `${directory}/src/$1` });
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
});

it('maps every workspace library and subpath export to an existing source file', () => {
  const fs = require('node:fs');
  const path = require('node:path');
  const libsDir = path.resolve(__dirname, '../..');
  const mapper = sourceModuleNameMapper();

  for (const entry of fs.readdirSync(libsDir, { withFileTypes: true })) {
    if (!entry.isDirectory() || entry.name === 'jest-preset') continue;
    const pkgPath = path.join(libsDir, entry.name, 'package.json');
    if (!fs.existsSync(pkgPath)) continue;
    const pkg = JSON.parse(fs.readFileSync(pkgPath, 'utf8'));
    const exportEntries = Object.entries(pkg.exports || {}).filter(([subpath]) => subpath !== './package.json');
    expect(exportEntries.length).toBeGreaterThan(0);
    for (const [subpath] of exportEntries) {
      const specifier = pkg.name + (subpath === '.' ? '' : subpath.slice(1));
      const key = `^${specifier.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}$`;
      expect(mapper[key]).toBeDefined();
      expect(mapper[key]).not.toMatch(/[/\\]dist[/\\]/);
      expect(fs.existsSync(mapper[key])).toBe(true);
    }
  }
  expect(mapper['^@lib-infrastructure/core$']).toBe(path.resolve(libsDir, 'core/src/index.ts'));
  expect(mapper['^@lib-infrastructure/database/testing$']).toBe(path.resolve(libsDir, 'database/testing/mongo-replica-set.cjs'));
});

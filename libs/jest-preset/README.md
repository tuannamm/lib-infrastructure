# Shared backend Jest preset

Use `const { baseConfig } = require('@lib-infrastructure/jest-preset'); module.exports = { ...baseConfig, rootDir: __dirname };` in `jest.config.cjs`.

Unit discovery excludes `*.integration.spec.ts` and `*.e2e.spec.ts`. Integration/e2e targets override `testMatch` and `testPathIgnorePatterns` (retain node_modules/dist). Run with `node -e "require('@lib-infrastructure/jest-preset/run-jest')" -- --config jest.config.cjs --runInBand`; the shared launcher supplies the VM modules flag. Test targets override inherited Nx dependencies with `dependsOn: []`: all infrastructure imports map to source, including package subpaths. Pure source suites need no VM modules. Nest 12 dependencies are native ESM: suites loading Nest require `NODE_OPTIONS=--experimental-vm-modules` with Jest 30 (verified: identical source suite fails with ERR_REQUIRE_ESM without the flag, then passes with it).

`tsconfigPathsModuleNameMapper(absoluteTsconfigPath)` resolves inherited tsconfig paths and absolute baseUrl using tsconfig-paths. Merge its result into `baseConfig.moduleNameMapper` when a project uses additional aliases. `sourceModuleNameMapper()` exposes the infrastructure source export mappings. Resolution uses normal package lookup, supporting hoisted and standalone npm workspaces.

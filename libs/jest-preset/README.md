# Shared backend Jest preset

Use `const { baseConfig } = require('@lib-infrastructure/jest-preset'); module.exports = { ...baseConfig, rootDir: __dirname };` in `jest.config.cjs`.

Unit discovery excludes `*.integration.spec.ts` and `*.e2e.spec.ts`. Integration/e2e targets override `testMatch` and `testPathIgnorePatterns` (retain node_modules/dist). Run with `node -e "require('@lib-infrastructure/jest-preset/run-jest')" -- --config jest.config.cjs --runInBand`; the shared launcher supplies the VM modules flag. Test targets override inherited Nx dependencies with `dependsOn: []`: all infrastructure imports map to source, including package subpaths. Pure source suites need no VM modules. Nest 12 dependencies are native ESM: suites loading Nest require `NODE_OPTIONS=--experimental-vm-modules` with Jest 30 (verified: identical source suite fails with ERR_REQUIRE_ESM without the flag, then passes with it).

`tsconfigPathsModuleNameMapper(absoluteTsconfigPath)` resolves inherited tsconfig paths and absolute baseUrl using tsconfig-paths. Merge its result into `baseConfig.moduleNameMapper` when a project uses additional aliases. `sourceModuleNameMapper()` exposes the infrastructure source export mappings. Resolution uses normal package lookup, supporting hoisted and standalone npm workspaces.

## Infrastructure checks and interrupted runs

`jest-preset:test:integration` is standalone: it tests disposable fallback and reclamation after SIGKILL. Shared-only assertions live in the separate, uncached `jest-preset:test:shared` target. Start shared infrastructure with `npm run test:infra:up` before running that target. Shared checks verify concurrent scopes, callback failure cleanup, publication history removal, and recovery of databases/vhosts/Redis state after a killed owner.

Every acquired scope has a timestamp in its name and a private lease manifest under `~/.cache/pmtest/leases` (override with `PMTEST_LEASE_DIR`). Manifests record only that scope's resource names and connection settings, use mode 0600, and refresh every 30 seconds or sooner for short leases. The default expiry is two hours; `PMTEST_LEASE_TTL_MS` must be at least 1000. Cleanup removes the manifest on success; failed cleanup retains an immediately expired manifest for retry.

Run `npm run test:infra:janitor` to reclaim expired scopes. `test:infra:up` also runs the janitor after services become ready. The janitor skips live owner PIDs and unexpired leases, rejects resource names outside the scope, and deletes Docker resources only when both the scope and test-owner labels match. It never sweeps arbitrary databases/vhosts or manager containers. Names and manifests from older helper versions are not swept without ownership evidence. Set `PMTEST_CONTAINER_PREFIX=ti5f` to name disposable containers and networks `ti5f-*` during verification.

Shared Centrifugo cleanup checks both HTTP status and the API response body; failures are reported through scope cleanup and retained leases instead of being swallowed.

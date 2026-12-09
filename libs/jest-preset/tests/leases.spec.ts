import { mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
const { buildScopeId } = require('../test-infra/defaults.cjs');
const { createScopeLease, reapExpiredTestScopes, validateOwnedManifest } = require('../test-infra/leases.cjs');

describe('test scope lease safety', () => {
  let directory: string;
  const savedDirectory = process.env.PMTEST_LEASE_DIR;
  beforeEach(() => {
    directory = mkdtempSync(join(tmpdir(), 'ti5f-leases-'));
    process.env.PMTEST_LEASE_DIR = directory;
  });
  afterEach(() => {
    if (savedDirectory === undefined) delete process.env.PMTEST_LEASE_DIR;
    else process.env.PMTEST_LEASE_DIR = savedDirectory;
    rmSync(directory, { recursive: true, force: true });
  });

  it('keeps a live owner even after expiry and removes its manifest on normal cleanup', async () => {
    const id = buildScopeId('lease-test', 'active');
    const lease = createScopeLease(id);
    try {
      const result = await reapExpiredTestScopes({ directory, now: Date.now() + 86_400_000 });
      expect(result.removed).toEqual([]);
      expect(result.retained).toEqual([`${id}.json`]);
      expect(JSON.parse(readFileSync(join(directory, `${id}.json`), 'utf8')).pid).toBe(process.pid);
    } finally { lease.finish(true); }
    expect(readdirSync(directory)).toEqual([]);
  });

  it('reaps only expired manifests with test ownership and no live owner', async () => {
    const id = buildScopeId('lease-test', 'dead');
    const manifest = { owner: 'pmtest-scope-v1', scopeId: id, pid: 0, createdAt: Date.now() - 2000, expiresAt: Date.now() - 1000, resources: {} };
    writeFileSync(join(directory, `${id}.json`), JSON.stringify(manifest));
    writeFileSync(join(directory, 'not-owned.json'), JSON.stringify({ ...manifest, owner: 'manager' }));
    expect(await reapExpiredTestScopes({ directory })).toEqual({ removed: [id], retained: ['not-owned.json'] });
    expect(readdirSync(directory)).toEqual(['not-owned.json']);
  });

  it.each([
    { mongo: { databases: ['admin'] } },
    { rabbitmq: { vhost: '/' } },
    { redis: { keyPrefix: '' } },
    { keycloak: { realms: ['master'] } },
    { centrifugo: { channels: ['#someone'] } },
  ])('refuses non-test resources before reclamation: %j', (resources) => {
    const id = buildScopeId('lease-test', 'unsafe');
    expect(() => validateOwnedManifest({ owner: 'pmtest-scope-v1', scopeId: id, createdAt: Date.now(), expiresAt: 0, resources }, `${id}.json`)).toThrow(/Refusing non-test/);
  });
});

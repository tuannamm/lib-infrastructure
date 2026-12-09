import { createPublicKey, verify } from 'node:crypto';
import { startFakeJwks, type FakeJwks } from '@lib-infrastructure/keycloak/testing';

describe('fake JWKS', () => {
  let fixture: FakeJwks;

  beforeEach(async () => {
    fixture = await startFakeJwks({ realm: 'fixture', audience: ['w-identity', 'account'], clientId: 'web' });
  });
  afterEach(async () => { await fixture?.close(); });

  it('serves only public RSA keys and signs Keycloak access-token claims', async () => {
    const response = await fetch(fixture.jwksUrl);
    expect(response.headers.get('content-type')).toBe('application/json');
    const { keys } = await response.json();
    expect(keys).toHaveLength(1);
    expect(keys[0]).toMatchObject({ kid: fixture.kid, kty: 'RSA', use: 'sig', alg: 'RS256' });
    expect(keys[0].d).toBeUndefined();
    const token = fixture.signToken({ sub: 'alice', realm_access: { roles: ['member'] } });
    const [header, payload, signature] = token.split('.');
    const claims = JSON.parse(Buffer.from(payload, 'base64url').toString());
    expect(claims).toMatchObject({
      sub: 'alice', iss: fixture.issuer, aud: ['w-identity', 'account'], azp: 'web',
      typ: 'Bearer', realm_access: { roles: ['member'] },
    });
    expect(claims.exp - claims.iat).toBe(300);
    expect(verify('RSA-SHA256', Buffer.from(`${header}.${payload}`),
      createPublicKey({ key: keys[0], format: 'jwk' }), Buffer.from(signature, 'base64url'))).toBe(true);
  });

  it('generates independent keys and ports for concurrent fixtures', async () => {
    const other = await startFakeJwks();
    try {
      expect(other.kid).not.toBe(fixture.kid);
      expect(new URL(other.issuer).port).not.toBe(new URL(fixture.issuer).port);
      const first = await (await fetch(fixture.jwksUrl)).json();
      const second = await (await fetch(other.jwksUrl)).json();
      expect(second.keys[0].n).not.toBe(first.keys[0].n);
    } finally { await other.close(); }
  });

  it('supports the short JWKS path and rejects other paths and methods', async () => {
    expect((await fetch(new URL('/jwks.json', fixture.issuer))).status).toBe(200);
    expect((await fetch(new URL('/missing', fixture.issuer))).status).toBe(404);
    expect((await fetch(fixture.jwksUrl, { method: 'POST' })).status).toBe(405);
  });

  it('closes idempotently and releases the listener', async () => {
    await Promise.all([fixture.close(), fixture.close()]);
    await fixture.close();
    await expect(fetch(fixture.jwksUrl, { signal: AbortSignal.timeout(1000) })).rejects.toThrow();
  });
});

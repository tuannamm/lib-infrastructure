import { generateKeyPair, randomUUID, sign } from 'node:crypto';
import { createServer } from 'node:http';
import { promisify } from 'node:util';

export interface FakeJwksOptions {
  /** Bind to 0.0.0.0 when a Docker container must fetch the public keys. */
  host?: string;
  realm?: string;
  audience?: string | string[];
  clientId?: string;
}

export interface FakeAccessTokenClaims {
  sub: string;
  iss?: string;
  aud?: string | string[];
  azp?: string;
  iat?: number;
  exp?: number;
  typ?: string;
  realm_access?: { roles: string[] };
  [claim: string]: unknown;
}

export interface FakeJwks {
  issuer: string;
  jwksUrl: string;
  audience: string | string[];
  kid: string;
  /** Claims override defaults, including issuer and expiry for rejection tests. */
  signToken(claims: FakeAccessTokenClaims): string;
  /** Idempotent; always await this in suite teardown. */
  close(): Promise<void>;
}

/** Test-only RS256 issuer. Does not emulate login, sessions or the Admin API. */
export async function startFakeJwks(options: FakeJwksOptions = {}): Promise<FakeJwks> {
  const { publicKey, privateKey } = await promisify(generateKeyPair)('rsa', {
    modulusLength: 2048,
  });
  const kid = randomUUID();
  const audience = options.audience ?? 'w-identity';
  const realm = encodeURIComponent(options.realm ?? `test-${randomUUID()}`);
  const certsPath = `/realms/${realm}/protocol/openid-connect/certs`;
  const body = JSON.stringify({
    keys: [{ ...publicKey.export({ format: 'jwk' }), kid, alg: 'RS256', use: 'sig' }],
  });
  const server = createServer((request, response) => {
    if (request.url !== certsPath && request.url !== '/jwks.json') {
      response.writeHead(404).end();
      return;
    }
    if (request.method !== 'GET') {
      response.writeHead(405, { allow: 'GET' }).end();
      return;
    }
    response.writeHead(200, { 'content-type': 'application/json' }).end(body);
  });
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(0, options.host ?? '127.0.0.1', () => {
      server.removeListener('error', reject);
      resolve();
    });
  });
  const address = server.address();
  if (!address || typeof address === 'string') {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    throw new Error('Fake JWKS server did not bind a TCP port');
  }
  const issuer = `http://127.0.0.1:${address.port}/realms/${realm}`;
  let closing: Promise<void> | undefined;
  return {
    issuer,
    jwksUrl: `${issuer}/protocol/openid-connect/certs`,
    audience,
    kid,
    signToken(claims) {
      const now = Math.floor(Date.now() / 1000);
      const payload = {
        iss: issuer,
        aud: audience,
        azp: options.clientId ?? (Array.isArray(audience) ? audience[0] : audience),
        iat: now,
        exp: now + 300,
        jti: randomUUID(),
        typ: 'Bearer',
        ...claims,
      };
      const header = Buffer.from(JSON.stringify({ alg: 'RS256', typ: 'JWT', kid })).toString('base64url');
      const data = `${header}.${Buffer.from(JSON.stringify(payload)).toString('base64url')}`;
      return `${data}.${sign('RSA-SHA256', Buffer.from(data), privateKey).toString('base64url')}`;
    },
    close() {
      closing ??= new Promise<void>((resolve, reject) => {
        server.close((error) => error ? reject(error) : resolve());
      });
      return closing;
    },
  };
}

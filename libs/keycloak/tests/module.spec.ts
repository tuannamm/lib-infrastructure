export {};
const cleanups: Array<() => unknown | Promise<unknown>> = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
});
require('reflect-metadata');
const assert = require('node:assert/strict');
const { Module, Inject, Injectable } = require('@nestjs/common');
const { NestFactory } = require('@nestjs/core');
const {
  KeycloakModule,
  KeycloakHttpClient,
  KeycloakError,
} = require('../src');

const options = {
  keycloakUrl: 'http://explicit',
  realm: 'pm',
  clientId: 'worker',
  clientSecret: 'private-secret',
};
const keys = [
  'KEYCLOAK_URL',
  'KEYCLOAK_REALM',
  'KEYCLOAK_CLIENT_ID',
  'KEYCLOAK_CLIENT_SECRET',
  'KEYCLOAK_TIMEOUT_MS',
];
function setup( values = {}) {
  const previous = keys.map((key) => process.env[key]);
  for (const key of keys) {
    if (values[key] === undefined) delete process.env[key];
    else process.env[key] = values[key];
  }
  cleanups.push(() =>
    keys.forEach((key, i) => {
      if (previous[i] === undefined) delete process.env[key];
      else process.env[key] = previous[i];
    }),
  );
  return jest.spyOn(globalThis, 'fetch').mockImplementation(async (url) =>
    url.endsWith('/token')
      ? Response.json({ access_token: 'private-token', expires_in: 300 })
      : Response.json([]),
  );
}
async function bootstrap( registration) {
  class Worker {
    constructor(client) {
      this.client = client;
    }
  }
  Injectable()(Worker);
  Inject(KeycloakHttpClient)(Worker, undefined, 0);
  class Feature {}
  Module({ imports: [registration], providers: [Worker] })(Feature);
  const app = await NestFactory.createApplicationContext(Feature, {
    logger: false,
    abortOnError: false,
  });
  cleanups.push(() => app.close());
  return app.get(Worker).client;
}

test('direct import reads ENV at provider initialization and injects the client without network', async () => {
  const fetcher = setup();
  const registration = KeycloakModule; // ENV can be loaded after module imports.
  Object.assign(process.env, {
    KEYCLOAK_URL: 'http://env',
    KEYCLOAK_REALM: 'env-realm',
    KEYCLOAK_CLIENT_ID: 'env-client',
    KEYCLOAK_CLIENT_SECRET: 'env-secret',
  });
  const client = await bootstrap( registration);
  assert.ok(client instanceof KeycloakHttpClient);
  assert.equal(fetcher.mock.calls.length, 0);
  await client.json('/users');
  assert.equal(
    fetcher.mock.calls[1][0],
    'http://env/admin/realms/env-realm/users',
  );
});

test('forRoot overrides ENV and does not instantiate an ENV default registration', async () => {
  const fetcher = setup( {
    KEYCLOAK_URL: 'invalid',
    KEYCLOAK_TIMEOUT_MS: 'invalid',
  });
  const client = await bootstrap(
    KeycloakModule.forRoot({ ...options, timeoutMs: 50 }),
  );
  assert.equal(fetcher.mock.calls.length, 0);
  await client.json('/users');
  assert.equal(
    fetcher.mock.calls[1][0],
    'http://explicit/admin/realms/pm/users',
  );
});

test('forRootAsync imports and injects a provider; works with no default ENV', async () => {
  const fetcher = setup();
  const token = Symbol('connection');
  class ConfigModule {}
  Module({
    providers: [{ provide: token, useValue: options }],
    exports: [token],
  })(ConfigModule);
  let calls = 0;
  const client = await bootstrap(
    KeycloakModule.forRootAsync({
      imports: [ConfigModule],
      inject: [token],
      useFactory: async (injected) => {
        calls++;
        assert.equal(injected, options);
        return injected;
      },
    }),
  );
  assert.equal(calls, 1);
  assert.equal(fetcher.mock.calls.length, 0);
  await client.json('/users');
  assert.equal(fetcher.mock.calls.length, 2);
});

test('invalid configuration fails bootstrap without calling the network', async () => {
  const fetcher = setup();
  for (const registration of [
    KeycloakModule,
    KeycloakModule.forRoot({ ...options, keycloakUrl: 'bad' }),
    KeycloakModule.forRootAsync({
      useFactory: async () => ({ ...options, realm: '' }),
    }),
  ]) {
    await assert.rejects(
      bootstrap( registration),
      (error) =>
        error instanceof KeycloakError && error.kind === 'configuration',
    );
  }
  assert.equal(fetcher.mock.calls.length, 0);
});

test('client is scoped to modules that import KeycloakModule', async () => {
  setup();
  class Sibling {}
  Module({
    providers: [
      {
        provide: 'consumer',
        inject: [KeycloakHttpClient],
        useFactory: (client) => client,
      },
    ],
  })(Sibling);
  class Root {}
  Module({ imports: [KeycloakModule.forRoot(options), Sibling] })(Root);
  await assert.rejects(
    NestFactory.createApplicationContext(Root, {
      logger: false,
      abortOnError: false,
    }),
    /KeycloakHttpClient/,
  );
});

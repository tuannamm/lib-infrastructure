'use strict';

const {
  ALL_SERVICES,
  SHARED_CONTAINERS,
  buildMinioBucketName,
  buildMongoDbName,
  buildScopeId,
  getSharedInfraConfig,
  withMongoDatabaseName,
  withRabbitMQVhost,
} = require('./defaults.cjs');
const {
  removeDisposableResources,
  startDisposableServices,
} = require('./disposable.cjs');
const {
  createMinioBucket,
  createRabbitMQVhost,
  deleteKeycloakRealms,
  deleteMinioBuckets,
  deleteRabbitMQVhost,
  deleteRedisPrefix,
  dropMongoDatabases,
  isSharedServiceReady,
  removeCentrifugoHistories,
  signCentrifugoClientToken,
} = require('./probes.cjs');

const VALID_MODES = new Set(['auto', 'shared', 'disposable']);
const { createScopeLease, reapExpiredTestScopes } = require('./leases.cjs');
const VALID_SERVICES = new Set(ALL_SERVICES);

function validateOptions(options) {
  if (!options || typeof options !== 'object') {
    throw new Error('acquireTestInfra options must be an object');
  }
  if (typeof options.project !== 'string' || !options.project.trim()) {
    throw new Error('acquireTestInfra options.project must be a non-empty string');
  }
  if (!Array.isArray(options.services) || options.services.length === 0) {
    throw new Error('acquireTestInfra options.services must be a non-empty array');
  }
  const services = [];
  const seen = new Set();
  for (const svc of options.services) {
    if (!VALID_SERVICES.has(svc)) {
      throw new Error(
        `Invalid test infra service "${String(svc)}". Expected one of: ${ALL_SERVICES.join(', ')}`,
      );
    }
    if (!seen.has(svc)) {
      seen.add(svc);
      services.push(svc);
    }
  }
  const rawMode = options.mode ?? process.env.PMTEST_INFRA_MODE ?? 'auto';
  if (!VALID_MODES.has(rawMode)) {
    throw new Error(
      `Invalid test infra mode "${String(rawMode)}". Expected auto, shared, or disposable`,
    );
  }
  return {
    ...options,
    services,
    mode: rawMode,
  };
}

async function acquireTestInfra(rawOptions) {
  const options = validateOptions(rawOptions);
  const config = getSharedInfraConfig();
  const scopeId = buildScopeId(options.project, options.suite);
  const label = process.env.AO_SESSION_ID || scopeId;
  const needsCustomCentrifugo = Boolean(
    options.centrifugo &&
      (options.centrifugo.jwksUrl ||
        options.centrifugo.issuer ||
        options.centrifugo.audience),
  );

  if (options.mode === 'shared' && needsCustomCentrifugo) {
    throw new Error(
      'Custom Centrifugo JWKS settings require mode "auto" or "disposable"',
    );
  }

  const sharedReadyMap = {};
  if (options.mode !== 'disposable') {
    await Promise.all(
      options.services.map(async (service) => {
        if (service === 'centrifugo' && needsCustomCentrifugo) {
          sharedReadyMap[service] = false;
          return;
        }
        sharedReadyMap[service] = await isSharedServiceReady(
          service,
          config,
          1500,
        );
      }),
    );

    if (options.mode === 'shared') {
      const missing = options.services.filter((svc) => !sharedReadyMap[svc]);
      if (missing.length > 0) {
        throw new Error(
          `Shared test infra services not ready (${missing.join(', ')}). Start shared infra with "npm run test:infra:up".`,
        );
      }
    }
  }

  const disposableNeeded = options.services.filter((svc) =>
    options.mode === 'disposable' ? true : !sharedReadyMap[svc],
  );

  let disposable = null;
  let exitHandler = null;
  let cleanupPromise = null;

  const trackedMongoDbs = new Set();
  const trackedKeycloakRealms = new Set();
  const trackedCentrifugoChannels = new Set();
  const trackedMinioBuckets = new Set();
  let createdRabbitVhost = null;
  let createdRedisKeyPrefix = null;

  let mongoScope;
  let rabbitmqScope;
  let redisScope;
  let keycloakScope;
  let centrifugoScope;
  let minioScope;
  const lease = createScopeLease(scopeId);

  const cleanup = async () => {
    if (cleanupPromise) return cleanupPromise;
    cleanupPromise = (async () => {
      if (exitHandler) {
        process.off('exit', exitHandler);
        exitHandler = null;
      }
      const errors = [];
      const capture = async (step, action) => {
        try {
          await action();
        } catch (err) {
          errors.push(
            new Error(`${step}: ${err instanceof Error ? err.message : String(err)}`),
          );
        }
      };

      await Promise.all([
        mongoScope && mongoScope.shared && trackedMongoDbs.size > 0
          ? capture('mongo.dropDatabases', () =>
              dropMongoDatabases(
                mongoScope.baseUri,
                [...trackedMongoDbs],
                SHARED_CONTAINERS.mongo,
              ),
            )
          : Promise.resolve(),
        rabbitmqScope && rabbitmqScope.shared && createdRabbitVhost
          ? capture('rabbitmq.deleteVhost', () =>
              deleteRabbitMQVhost(
                rabbitmqScope.managementUrl,
                rabbitmqScope.user,
                rabbitmqScope.password,
                createdRabbitVhost,
              ),
            )
          : Promise.resolve(),
        redisScope && redisScope.shared && createdRedisKeyPrefix
          ? capture('redis.deletePrefix', () =>
              deleteRedisPrefix(redisScope.uri, createdRedisKeyPrefix),
            )
          : Promise.resolve(),
        centrifugoScope &&
        centrifugoScope.shared &&
        trackedCentrifugoChannels.size > 0
          ? capture('centrifugo.historyRemove', () =>
              removeCentrifugoHistories(
                centrifugoScope.apiUrl,
                centrifugoScope.apiKey,
                [...trackedCentrifugoChannels],
              ),
            )
          : Promise.resolve(),
        keycloakScope && keycloakScope.shared && trackedKeycloakRealms.size > 0
          ? capture('keycloak.deleteRealms', () =>
              deleteKeycloakRealms(
                keycloakScope.url,
                keycloakScope.adminUser,
                keycloakScope.adminPassword,
                [...trackedKeycloakRealms],
              ),
            )
          : Promise.resolve(),
        minioScope && minioScope.shared && trackedMinioBuckets.size > 0
          ? capture('minio.deleteBuckets', () =>
              deleteMinioBuckets(
                minioScope.endpoint,
                minioScope.accessKey,
                minioScope.secretKey,
                minioScope.region,
                [...trackedMinioBuckets],
              ),
            )
          : Promise.resolve(),
      ]);

      if (disposable) {
        await capture('disposable.remove', async () => {
          removeDisposableResources(
            disposable.containerIds,
            disposable.networkName,
          );
        });
      }

      lease.finish(errors.length === 0);
      if (errors.length > 0) {
        throw new AggregateError(
          errors,
          `Test infra cleanup failed for scope ${scopeId}`,
        );
      }
    })();
    return cleanupPromise;
  };

  try {
    if (disposableNeeded.length > 0) {
      lease.update({ disposable: true });
      disposable = await startDisposableServices(
        disposableNeeded,
        options,
        scopeId,
        label,
      );
      exitHandler = () => {
        removeDisposableResources(
          disposable.containerIds,
          disposable.networkName,
        );
      };
      process.once('exit', exitHandler);
    }

    if (options.services.includes('mongo')) {
      const dispMongo = disposable?.services.mongo;
      const shared = !dispMongo;
      const baseUri = dispMongo ? dispMongo.baseUri : config.mongoUri;
      const replicaSet = dispMongo ? dispMongo.replicaSet : config.mongoReplicaSet;
      const dbName = buildMongoDbName(scopeId);
      trackedMongoDbs.add(dbName);

      const trackDatabase = (name) => {
        if (typeof name === 'string' && name.trim()) {
          trackedMongoDbs.add(name.trim());
          if (shared) lease.update({ mongo: { baseUri, databases: [...trackedMongoDbs] } });
        }
        return name;
      };
      const databaseName = (subName) => trackDatabase(buildMongoDbName(scopeId, subName));
      const databaseUri = (subName) => withMongoDatabaseName(baseUri, databaseName(subName));

      mongoScope = {
        shared,
        baseUri,
        replicaSet,
        dbName,
        uri: withMongoDatabaseName(baseUri, dbName),
        databaseName,
        databaseUri,
        trackDatabase,
        get trackedDatabases() {
          return [...trackedMongoDbs];
        },
      };
      if (shared) lease.update({ mongo: { baseUri, databases: [...trackedMongoDbs] } });
    }

    if (options.services.includes('rabbitmq')) {
      const dispRmq = disposable?.services.rabbitmq;
      const shared = !dispRmq;
      const baseUri = dispRmq ? dispRmq.baseUri : config.rabbitmqUri;
      const managementUrl = dispRmq
        ? dispRmq.managementUrl
        : config.rabbitmqManagementUrl;
      const user = dispRmq ? dispRmq.user : config.rabbitmqUser;
      const password = dispRmq ? dispRmq.password : config.rabbitmqPassword;
      const vhost = scopeId;

      if (shared) lease.update({ rabbitmq: { managementUrl, user, password, vhost } });
      await createRabbitMQVhost(managementUrl, user, password, vhost);
      createdRabbitVhost = vhost;

      rabbitmqScope = {
        shared,
        vhost,
        baseUri,
        uri: withRabbitMQVhost(baseUri, vhost),
        managementUrl,
        user,
        password,
      };
    }

    if (options.services.includes('redis')) {
      const dispRedis = disposable?.services.redis;
      const shared = !dispRedis;
      const uri = dispRedis ? dispRedis.uri : config.redisUri;
      const keyPrefix = `t:${scopeId}:`;
      createdRedisKeyPrefix = keyPrefix;
      if (shared) lease.update({ redis: { uri, keyPrefix } });

      redisScope = {
        shared,
        uri,
        keyPrefix,
        key: (suffix) => `${keyPrefix}${String(suffix)}`,
      };
    }

    if (options.services.includes('keycloak')) {
      const dispKc = disposable?.services.keycloak;
      const shared = !dispKc;
      const url = dispKc ? dispKc.url : config.keycloakUrl;
      const adminUser = dispKc ? dispKc.adminUser : config.keycloakAdminUser;
      const adminPassword = dispKc
        ? dispKc.adminPassword
        : config.keycloakAdminPassword;
      const realmPrefix = `t-${scopeId.replace(/_/g, '-')}-`;

      const trackRealm = (realm) => {
        if (typeof realm === 'string' && realm.trim()) {
          trackedKeycloakRealms.add(realm.trim());
          if (shared) lease.update({ keycloak: { url, adminUser, adminPassword, realms: [...trackedKeycloakRealms] } });
        }
        return realm;
      };
      const realmName = (suffix) => {
        const cleanSuffix =
          suffix !== undefined && suffix !== null && String(suffix).trim()
            ? String(suffix)
                .trim()
                .toLowerCase()
                .replace(/[^a-z0-9-]+/g, '-')
                .replace(/^-+|-+$/g, '')
            : 'default';
        return trackRealm(`${realmPrefix}${cleanSuffix || 'default'}`);
      };

      keycloakScope = {
        shared,
        url,
        adminUser,
        adminPassword,
        realmPrefix,
        realmName,
        trackRealm,
      };
    }

    if (options.services.includes('centrifugo')) {
      const dispCent = disposable?.services.centrifugo;
      const shared = !dispCent;
      const httpUrl = dispCent ? dispCent.httpUrl : config.centrifugoHttpUrl;
      const apiUrl = dispCent ? dispCent.apiUrl : config.centrifugoApiUrl;
      const wsUrl = dispCent ? dispCent.wsUrl : config.centrifugoWsUrl;
      const apiKey = dispCent ? dispCent.apiKey : config.centrifugoApiKey;
      const hmacSecret = dispCent
        ? dispCent.hmacSecret
        : config.centrifugoHmacSecret;
      const channelPrefix = `${scopeId}#`;
      const namespacePrefix = `${scopeId}_`;

      const trackChannel = (ch) => {
        if (typeof ch === 'string' && ch.trim()) {
          trackedCentrifugoChannels.add(ch.trim());
          if (shared) lease.update({ centrifugo: { apiUrl, apiKey, channels: [...trackedCentrifugoChannels] } });
        }
        return ch;
      };

      centrifugoScope = {
        shared,
        httpUrl,
        apiUrl,
        wsUrl,
        apiKey,
        hmacSecret,
        channelPrefix,
        namespacePrefix,
        userChannel: (userId) => trackChannel(`${channelPrefix}${String(userId)}`),
        channel: (name) => trackChannel(`${namespacePrefix}${String(name)}`),
        trackChannel,
        signClientToken: (sub, tokenOptions) => {
          if (!hmacSecret) {
            throw new Error(
              'signClientToken requires HMAC-configured Centrifugo (custom JWKS mode uses external JWTs)',
            );
          }
          return signCentrifugoClientToken(hmacSecret, sub, tokenOptions);
        },
      };
    }

    if (options.services.includes('minio')) {
      const dispMinio = disposable?.services.minio;
      const shared = !dispMinio;
      const endpoint = dispMinio ? dispMinio.endpoint : config.minioEndpoint;
      const accessKey = dispMinio ? dispMinio.accessKey : config.minioAccessKey;
      const secretKey = dispMinio ? dispMinio.secretKey : config.minioSecretKey;
      const region = dispMinio ? dispMinio.region : config.minioRegion;
      const ownedBucketBase = buildMinioBucketName(scopeId);
      const isOwnedBucket = (name) =>
        name === ownedBucketBase || name.startsWith(`${ownedBucketBase}-`);

      const assertValidBucket = (name) => {
        if (typeof name !== 'string' || !name.trim()) {
          throw new Error('MinIO bucket name must be a non-empty string');
        }
        const trimmed = name.trim();
        if (shared && !isOwnedBucket(trimmed)) {
          throw new Error(
            `Refusing non-test MinIO bucket "${trimmed}" on shared infra; use bucketName()`,
          );
        }
        return trimmed;
      };

      const trackBucket = (name) => {
        const trimmed = assertValidBucket(name);
        trackedMinioBuckets.add(trimmed);
        if (shared) {
          lease.update({
            minio: {
              endpoint,
              accessKey,
              secretKey,
              region,
              buckets: [...trackedMinioBuckets],
            },
          });
        }
        return trimmed;
      };

      const bucketName = (subName) =>
        trackBucket(buildMinioBucketName(scopeId, subName));

      const createBucket = async (name) => {
        const target =
          name !== undefined && name !== null && String(name).trim() !== ''
            ? assertValidBucket(name)
            : bucketName();
        trackBucket(target);
        await createMinioBucket(endpoint, accessKey, secretKey, region, target);
        return target;
      };

      const bucket = await createBucket(ownedBucketBase);

      minioScope = {
        shared,
        endpoint,
        accessKey,
        secretKey,
        region,
        bucket,
        bucketName,
        createBucket,
        trackBucket,
        get trackedBuckets() {
          return [...trackedMinioBuckets];
        },
      };
    }

    const usedShared = options.services.some((svc) => sharedReadyMap[svc]);
    const usedDisposable = disposableNeeded.length > 0;
    const effectiveMode =
      usedShared && usedDisposable
        ? 'mixed'
        : usedShared
          ? 'shared'
          : 'disposable';

    return {
      scopeId,
      mode: effectiveMode,
      mongo: mongoScope,
      rabbitmq: rabbitmqScope,
      redis: redisScope,
      keycloak: keycloakScope,
      centrifugo: centrifugoScope,
      minio: minioScope,
      cleanup,
    };
  } catch (error) {
    await cleanup().catch(() => undefined);
    throw error;
  }
}

async function withTestInfra(options, fn) {
  const scope = await acquireTestInfra(options);
  try {
    return await fn(scope);
  } finally {
    await scope.cleanup();
  }
}

/**
 * Test-only: services never create indexes (w-index-generator does), so suites that depend on
 * unique, TTL or query-plan indexes create exactly the ones they need in their own setup.
 * `db` is a MongoDB `Db` or a Mongoose connection; specs run sequentially.
 */
async function createTestIndexes(db, specs) {
  const target = db.db ?? db;
  for (const { collection, keys, options } of specs) {
    await target.collection(collection).createIndex(keys, options ?? {});
  }
}

module.exports = {
  createTestIndexes,
  reapExpiredTestScopes,
  ALL_SERVICES,
  SHARED_CONTAINERS,
  getSharedInfraConfig,
  isSharedServiceReady,
  buildScopeId,
  buildMongoDbName,
  buildMinioBucketName,
  withMongoDatabaseName,
  withRabbitMQVhost,
  acquireTestInfra,
  withTestInfra,
};

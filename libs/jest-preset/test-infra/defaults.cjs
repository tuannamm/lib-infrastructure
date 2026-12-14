'use strict';

const { createHash, randomBytes } = require('node:crypto');

const ALL_SERVICES = Object.freeze([
  'mongo',
  'rabbitmq',
  'redis',
  'keycloak',
  'centrifugo',
  'minio',
]);

const SHARED_CONTAINERS = Object.freeze({
  mongo: 'pmtest-mongodb',
  rabbitmq: 'pmtest-rabbitmq',
  redis: 'pmtest-redis',
  keycloak: 'pmtest-keycloak',
  centrifugo: 'pmtest-centrifugo',
  minio: 'pmtest-minio',
});

const DEFAULT_MINIO_IMAGE = 'pgsty/minio:RELEASE.2026-08-04T00-00-00Z';

function parsePort(raw, fallback, label) {
  if (raw === undefined || String(raw).trim() === '') return fallback;
  const num = Number(String(raw).trim());
  if (!Number.isSafeInteger(num) || num < 1 || num > 65535) {
    throw new Error(`Invalid ${label}: ${String(raw)}`);
  }
  return num;
}

function getSharedInfraConfig(env = process.env) {
  const host = (env.PMTEST_HOST && env.PMTEST_HOST.trim()) || '127.0.0.1';

  const mongoPort = parsePort(env.PMTEST_MONGO_PORT, 27117, 'PMTEST_MONGO_PORT');
  const mongoReplicaSet =
    (env.PMTEST_MONGO_REPLICA_SET && env.PMTEST_MONGO_REPLICA_SET.trim()) || 'rs0';
  const mongoUri =
    (env.PMTEST_MONGO_URI && env.PMTEST_MONGO_URI.trim()) ||
    `mongodb://${host}:${mongoPort}/?replicaSet=${encodeURIComponent(mongoReplicaSet)}&directConnection=true`;

  const rabbitmqPort = parsePort(
    env.PMTEST_RABBITMQ_PORT,
    25672,
    'PMTEST_RABBITMQ_PORT',
  );
  const rabbitmqManagementPort = parsePort(
    env.PMTEST_RABBITMQ_MGMT_PORT,
    35672,
    'PMTEST_RABBITMQ_MGMT_PORT',
  );
  const rabbitmqUser =
    (env.PMTEST_RABBITMQ_USER && env.PMTEST_RABBITMQ_USER.trim()) || 'guest';
  const rabbitmqPassword =
    env.PMTEST_RABBITMQ_PASSWORD !== undefined && env.PMTEST_RABBITMQ_PASSWORD !== ''
      ? env.PMTEST_RABBITMQ_PASSWORD
      : 'guest';
  const rabbitmqUri =
    (env.PMTEST_RABBITMQ_URI && env.PMTEST_RABBITMQ_URI.trim()) ||
    `amqp://${encodeURIComponent(rabbitmqUser)}:${encodeURIComponent(rabbitmqPassword)}@${host}:${rabbitmqPort}`;
  const rabbitmqManagementUrl =
    (env.PMTEST_RABBITMQ_MGMT_URL && env.PMTEST_RABBITMQ_MGMT_URL.trim()) ||
    `http://${host}:${rabbitmqManagementPort}`;

  const redisPort = parsePort(env.PMTEST_REDIS_PORT, 26379, 'PMTEST_REDIS_PORT');
  const redisUri =
    (env.PMTEST_REDIS_URI && env.PMTEST_REDIS_URI.trim()) ||
    `redis://${host}:${redisPort}`;

  const keycloakPort = parsePort(
    env.PMTEST_KEYCLOAK_PORT,
    28081,
    'PMTEST_KEYCLOAK_PORT',
  );
  const keycloakUrl =
    (env.PMTEST_KEYCLOAK_URL && env.PMTEST_KEYCLOAK_URL.trim()) ||
    `http://${host}:${keycloakPort}`;
  const keycloakAdminUser =
    (env.PMTEST_KEYCLOAK_ADMIN && env.PMTEST_KEYCLOAK_ADMIN.trim()) || 'admin';
  const keycloakAdminPassword =
    env.PMTEST_KEYCLOAK_ADMIN_PASSWORD !== undefined &&
    env.PMTEST_KEYCLOAK_ADMIN_PASSWORD !== ''
      ? env.PMTEST_KEYCLOAK_ADMIN_PASSWORD
      : 'admin';

  const centrifugoPort = parsePort(
    env.PMTEST_CENTRIFUGO_PORT,
    28000,
    'PMTEST_CENTRIFUGO_PORT',
  );
  const centrifugoHttpUrl =
    (env.PMTEST_CENTRIFUGO_HTTP_URL && env.PMTEST_CENTRIFUGO_HTTP_URL.trim()) ||
    `http://${host}:${centrifugoPort}`;
  const centrifugoApiUrl =
    (env.PMTEST_CENTRIFUGO_API_URL && env.PMTEST_CENTRIFUGO_API_URL.trim()) ||
    `${centrifugoHttpUrl.replace(/\/+$/, '')}/api`;
  const centrifugoWsUrl =
    (env.PMTEST_CENTRIFUGO_WS_URL && env.PMTEST_CENTRIFUGO_WS_URL.trim()) ||
    `ws://${host}:${centrifugoPort}/connection/websocket`;
  const centrifugoApiKey =
    (env.PMTEST_CENTRIFUGO_API_KEY && env.PMTEST_CENTRIFUGO_API_KEY.trim()) ||
    'pmtest-centrifugo-api-key';
  const centrifugoHmacSecret =
    (env.PMTEST_CENTRIFUGO_HMAC_SECRET &&
      env.PMTEST_CENTRIFUGO_HMAC_SECRET.trim()) ||
    'pmtest-centrifugo-hmac-secret';

  const minioPort = parsePort(env.PMTEST_MINIO_PORT, 29000, 'PMTEST_MINIO_PORT');
  const minioEndpoint =
    (env.PMTEST_MINIO_ENDPOINT && env.PMTEST_MINIO_ENDPOINT.trim()) ||
    `http://${host}:${minioPort}`;
  const minioAccessKey =
    (env.PMTEST_MINIO_ACCESS_KEY && env.PMTEST_MINIO_ACCESS_KEY.trim()) ||
    'pmtest-minio';
  const minioSecretKey =
    env.PMTEST_MINIO_SECRET_KEY !== undefined &&
    env.PMTEST_MINIO_SECRET_KEY !== ''
      ? env.PMTEST_MINIO_SECRET_KEY
      : 'pmtest-minio-secret';
  const minioRegion =
    (env.PMTEST_MINIO_REGION && env.PMTEST_MINIO_REGION.trim()) || 'us-east-1';

  return Object.freeze({
    host,
    mongoPort,
    mongoReplicaSet,
    mongoUri,
    rabbitmqPort,
    rabbitmqManagementPort,
    rabbitmqUser,
    rabbitmqPassword,
    rabbitmqUri,
    rabbitmqManagementUrl,
    redisPort,
    redisUri,
    keycloakPort,
    keycloakUrl,
    keycloakAdminUser,
    keycloakAdminPassword,
    centrifugoPort,
    centrifugoHttpUrl,
    centrifugoApiUrl,
    centrifugoWsUrl,
    centrifugoApiKey,
    centrifugoHmacSecret,
    minioPort,
    minioEndpoint,
    minioAccessKey,
    minioSecretKey,
    minioRegion,
  });
}

function sanitizeSegment(value, maxLen) {
  const cleaned = String(value)
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
  if (!maxLen || cleaned.length <= maxLen) {
    return cleaned;
  }
  return cleaned.slice(0, maxLen).replace(/_+$/g, '');
}

function buildScopeId(project, suite, randomHex) {
  if (typeof project !== 'string' || !project.trim()) {
    throw new Error('Test infra project name must be a non-empty string');
  }
  const proj = sanitizeSegment(project, 8) || 'proj';
  const su = suite !== undefined && suite !== null ? sanitizeSegment(suite, 6) : '';
  const hexSource =
    randomHex !== undefined
      ? sanitizeSegment(randomHex, 8)
      : randomBytes(4).toString('hex');
  const hex = hexSource || randomBytes(4).toString('hex');
  const parts = ['t', Date.now().toString(36), proj];
  if (su) parts.push(su);
  parts.push(hex);
  const id = parts.join('_');
  return id.length <= 40 ? id : id.slice(0, 40).replace(/_+$/g, '');
}

function buildMongoDbName(scopeId, subName) {
  const base = sanitizeSegment(scopeId, 40) || 't_scope';
  if (subName === undefined || subName === null || String(subName).trim() === '') {
    return base;
  }
  const sub = sanitizeSegment(subName, 20);
  if (!sub) return base;
  const candidate = `${base}_${sub}`;
  if (Buffer.byteLength(candidate, 'utf8') <= 63) {
    return candidate;
  }
  const suffixHash = createHash('sha256')
    .update(String(subName))
    .digest('hex')
    .slice(0, 6);
  const maxBaseLen = Math.max(1, 63 - 1 - suffixHash.length);
  return `${base.slice(0, maxBaseLen)}_${suffixHash}`;
}

function withMongoDatabaseName(baseUri, dbName) {
  const url = new URL(baseUri);
  url.pathname = `/${encodeURIComponent(dbName)}`;
  return url.toString();
}

function withRabbitMQVhost(baseUri, vhost) {
  const url = new URL(baseUri);
  url.pathname = `/${encodeURIComponent(vhost)}`;
  return url.toString();
}

function sanitizeBucketSegment(value, maxLen) {
  const cleaned = String(value)
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, '-')
    .replace(/-+/g, '-')
    .replace(/^-+|-+$/g, '');
  if (!maxLen || cleaned.length <= maxLen) {
    return cleaned;
  }
  return cleaned.slice(0, maxLen).replace(/-+$/g, '');
}

function buildMinioBucketName(scopeId, subName) {
  const base = sanitizeBucketSegment(scopeId, 40) || 't-scope';
  if (subName === undefined || subName === null || String(subName).trim() === '') {
    return base;
  }
  const sub = sanitizeBucketSegment(subName, 20);
  if (!sub) return base;
  const candidate = `${base}-${sub}`;
  if (candidate.length <= 63) {
    return candidate;
  }
  const suffixHash = createHash('sha256')
    .update(String(subName))
    .digest('hex')
    .slice(0, 6);
  const maxBaseLen = Math.max(1, 63 - 1 - suffixHash.length);
  return `${base.slice(0, maxBaseLen).replace(/-+$/g, '')}-${suffixHash}`;
}

module.exports = {
  ALL_SERVICES,
  SHARED_CONTAINERS,
  DEFAULT_MINIO_IMAGE,
  getSharedInfraConfig,
  sanitizeSegment,
  buildScopeId,
  buildMongoDbName,
  buildMinioBucketName,
  withMongoDatabaseName,
  withRabbitMQVhost,
};

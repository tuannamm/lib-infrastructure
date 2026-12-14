'use strict';

const { mkdirSync, readFileSync, readdirSync, renameSync, unlinkSync, writeFileSync } = require('node:fs');
const { homedir } = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');
const {
  deleteKeycloakRealms, deleteMinioBuckets, deleteRabbitMQVhost, deleteRedisPrefix,
  dropMongoDatabases, removeCentrifugoHistories,
} = require('./probes.cjs');

const OWNER = 'pmtest-scope-v1';
const SCOPE = /^t_[a-z0-9]{8,10}_[a-z0-9_]+_[a-z0-9]{8}$/;
const leaseDirectory = () => process.env.PMTEST_LEASE_DIR || path.join(homedir(), '.cache', 'pmtest', 'leases');

function save(file, manifest) {
  const temporary = `${file}.${process.pid}.tmp`;
  writeFileSync(temporary, JSON.stringify(manifest), { mode: 0o600 });
  renameSync(temporary, file);
}

function createScopeLease(scopeId) {
  if (!SCOPE.test(scopeId)) throw new Error('Invalid test scope identifier');
  const ttl = Number(process.env.PMTEST_LEASE_TTL_MS || 7_200_000);
  if (!Number.isSafeInteger(ttl) || ttl < 1000) throw new Error('PMTEST_LEASE_TTL_MS must be at least 1000');
  const directory = leaseDirectory();
  mkdirSync(directory, { recursive: true, mode: 0o700 });
  const file = path.join(directory, `${scopeId}.json`);
  const manifest = { owner: OWNER, scopeId, pid: process.pid, createdAt: Date.now(), expiresAt: Date.now() + ttl, resources: {} };
  save(file, manifest);
  const timer = setInterval(() => {
    manifest.expiresAt = Date.now() + ttl;
    save(file, manifest);
  }, Math.max(500, Math.min(30_000, Math.floor(ttl / 3))));
  timer.unref();
  return {
    update(resources) {
      Object.assign(manifest.resources, resources);
      manifest.expiresAt = Date.now() + ttl;
      save(file, manifest);
    },
    finish(success) {
      clearInterval(timer);
      if (success) {
        try { unlinkSync(file); } catch (error) { if (error.code !== 'ENOENT') throw error; }
      } else {
        manifest.pid = 0;
        manifest.expiresAt = Date.now();
        save(file, manifest);
      }
    },
  };
}

function processAlive(pid) {
  if (!Number.isSafeInteger(pid) || pid <= 0) return false;
  try { process.kill(pid, 0); return true; }
  catch (error) { return error.code !== 'ESRCH'; }
}

function validateOwnedManifest(manifest, filename) {
  const id = manifest.scopeId;
  if (manifest.owner !== OWNER || typeof id !== 'string' || !SCOPE.test(id) || filename !== `${id}.json` ||
      !Number.isFinite(manifest.expiresAt) || !Number.isFinite(manifest.createdAt)) return false;
  const r = manifest.resources;
  if (!r || typeof r !== 'object') return false;
  const ownedDb = (name) => name === id || name.startsWith(`${id}_`);
  if (r.mongo && (!Array.isArray(r.mongo.databases) || !r.mongo.databases.every((name) => typeof name === 'string' && ownedDb(name)))) {
    throw new Error(`Refusing non-test Mongo database in lease ${id}`);
  }
  if (r.rabbitmq && r.rabbitmq.vhost !== id) throw new Error(`Refusing non-test RabbitMQ vhost in lease ${id}`);
  if (r.redis && r.redis.keyPrefix !== `t:${id}:`) throw new Error(`Refusing non-test Redis prefix in lease ${id}`);
  if (r.keycloak && (!Array.isArray(r.keycloak.realms) || !r.keycloak.realms.every((name) => name.startsWith(`t-${id.replace(/_/g, '-')}-`)))) {
    throw new Error(`Refusing non-test Keycloak realm in lease ${id}`);
  }
  if (r.centrifugo && (!Array.isArray(r.centrifugo.channels) || !r.centrifugo.channels.every((name) => name.startsWith(`${id}#`) || name.startsWith(`${id}_`)))) {
    throw new Error(`Refusing non-test Centrifugo channel in lease ${id}`);
  }
  const ownedBucketBase = id.replace(/_/g, '-');
  const ownedBucket = (name) => name === ownedBucketBase || name.startsWith(`${ownedBucketBase}-`);
  if (r.minio && (!Array.isArray(r.minio.buckets) || !r.minio.buckets.every((name) => typeof name === 'string' && ownedBucket(name)))) {
    throw new Error(`Refusing non-test MinIO bucket in lease ${id}`);
  }
  return true;
}

function removeOwnedDockerResources(scopeId) {
  // Both labels are required. Shared infrastructure and manager containers never carry these labels.
  for (const [kind, listArgs, removeArgs] of [
    ['container', ['ps', '-aq'], ['rm', '--force']],
    ['network', ['network', 'ls', '-q'], ['network', 'rm']],
  ]) {
    const listed = spawnSync('docker', [...listArgs, '--filter', `label=pmtest.owner=${OWNER}`, '--filter', `label=pmtest.scope=${scopeId}`], { encoding: 'utf8' });
    if (listed.error || listed.status !== 0) throw new Error(`Cannot list owned ${kind} resources for ${scopeId}`);
    const ids = listed.stdout.trim().split(/\s+/).filter(Boolean);
    if (ids.length) {
      const removed = spawnSync('docker', [...removeArgs, ...ids], { encoding: 'utf8' });
      if (removed.error || removed.status !== 0) throw new Error(`Cannot remove owned ${kind} resources for ${scopeId}`);
    }
  }
}

async function reapExpiredTestScopes({ directory = leaseDirectory(), now = Date.now() } = {}) {
  let files;
  try { files = readdirSync(directory); }
  catch (error) { if (error.code === 'ENOENT') return { removed: [], retained: [] }; throw error; }
  const removed = [], retained = [], errors = [];
  for (const filename of files.filter((name) => name.endsWith('.json'))) {
    const file = path.join(directory, filename);
    try {
      const manifest = JSON.parse(readFileSync(file, 'utf8'));
      if (!validateOwnedManifest(manifest, filename)) { retained.push(filename); continue; }
      if (manifest.expiresAt > now || processAlive(manifest.pid)) { retained.push(filename); continue; }
      const r = manifest.resources;
      if (r.mongo) await dropMongoDatabases(r.mongo.baseUri, r.mongo.databases);
      if (r.rabbitmq) await deleteRabbitMQVhost(r.rabbitmq.managementUrl, r.rabbitmq.user, r.rabbitmq.password, r.rabbitmq.vhost);
      if (r.redis) await deleteRedisPrefix(r.redis.uri, r.redis.keyPrefix);
      if (r.keycloak) await deleteKeycloakRealms(r.keycloak.url, r.keycloak.adminUser, r.keycloak.adminPassword, r.keycloak.realms);
      if (r.centrifugo) await removeCentrifugoHistories(r.centrifugo.apiUrl, r.centrifugo.apiKey, r.centrifugo.channels);
      if (r.minio) await deleteMinioBuckets(r.minio.endpoint, r.minio.accessKey, r.minio.secretKey, r.minio.region, r.minio.buckets);
      if (r.disposable) removeOwnedDockerResources(manifest.scopeId);
      unlinkSync(file);
      removed.push(manifest.scopeId);
    } catch (error) { errors.push(new Error(`${filename}: ${error.message}`)); }
  }
  if (errors.length) throw new AggregateError(errors, 'Test scope janitor failed');
  return { removed, retained };
}

module.exports = { createScopeLease, reapExpiredTestScopes, validateOwnedManifest };

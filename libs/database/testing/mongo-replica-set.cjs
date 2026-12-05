'use strict';

const { execFileSync, spawnSync } = require('node:child_process');
const { randomUUID } = require('node:crypto');

const DEFAULT_IMAGE = 'mongo:7';
const DEFAULT_REPLICA_SET = 'rs0';
const DEFAULT_TIMEOUT_MS = 60000;
const DEFAULT_REPLICA_KEY =
  'cHJvamVjdC1tYW5hZ2VtZW50LXRlc3QtcmVwbGljYS1zZXQta2V5';

function docker(args, timeoutMs = 120000) {
  const result = spawnSync('docker', args, {
    encoding: 'utf8',
    timeout: timeoutMs,
  });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    throw new Error(
      (result.stderr || result.stdout || `docker ${args[0]} failed`).trim(),
    );
  }
  return result.stdout.trim();
}

function buildReplicaSetUri({
  host = '127.0.0.1',
  port,
  replicaSet = DEFAULT_REPLICA_SET,
  username,
  password,
  authSource,
  dbName,
}) {
  if (!Number.isSafeInteger(Number(port)) || Number(port) < 1) {
    throw new Error(`Invalid MongoDB port: ${String(port)}`);
  }
  const credentials =
    username !== undefined && password !== undefined
      ? `${encodeURIComponent(username)}:${encodeURIComponent(password)}@`
      : '';
  const pathSegment = dbName ? `/${encodeURIComponent(dbName)}` : '/';
  const params = new URLSearchParams();
  if (credentials) {
    params.set('authSource', authSource || 'admin');
  }
  params.set('replicaSet', replicaSet);
  params.set('directConnection', 'true');
  return `mongodb://${credentials}${host}:${port}${pathSegment}?${params.toString()}`;
}

function withDatabaseName(baseUri, dbName) {
  const url = new URL(baseUri);
  url.pathname = `/${dbName}`;
  return url.toString();
}

async function waitUntil(check, deadline, label) {
  let lastError;
  while (Date.now() < deadline) {
    try {
      if (await check()) return;
    } catch (error) {
      lastError = error;
    }
    await new Promise((resolve) => setTimeout(resolve, 250));
  }
  const detail =
    lastError instanceof Error ? `: ${lastError.message}` : '';
  throw new Error(`Timed out waiting for ${label}${detail}`);
}

async function stopMongoReplicaSet(containerId) {
  if (!containerId) return;
  try {
    execFileSync('docker', ['rm', '--force', containerId], { stdio: 'pipe' });
  } catch {
    // Container may already be removed (--rm).
  }
}

async function startMongoReplicaSet(options = {}) {
  const {
    image = DEFAULT_IMAGE,
    replicaSet = DEFAULT_REPLICA_SET,
    username,
    password,
    authSource = 'admin',
    timeoutMs = DEFAULT_TIMEOUT_MS,
    label = process.env.AO_SESSION_ID || `jest-${process.pid}-${randomUUID().slice(0, 8)}`,
  } = options;

  const hasAuth = username !== undefined && password !== undefined;
  const runArgs = [
    'run',
    '--detach',
    '--rm',
    '--label',
    `ao.session=${label}`,
    '--publish',
    '127.0.0.1::27017',
  ];

  if (hasAuth) {
    runArgs.push(
      '--env',
      `MONGO_INITDB_ROOT_USERNAME=${username}`,
      '--env',
      `MONGO_INITDB_ROOT_PASSWORD=${password}`,
      '--env',
      `MONGO_REPLICA_KEY=${DEFAULT_REPLICA_KEY}`,
      '--entrypoint',
      '/bin/bash',
      image,
      '-c',
      `set -euo pipefail; printf '%s\\n' "$MONGO_REPLICA_KEY" > /tmp/mongo-keyfile; chmod 400 /tmp/mongo-keyfile; chown mongodb:mongodb /tmp/mongo-keyfile; exec docker-entrypoint.sh mongod --replSet ${replicaSet} --bind_ip_all --keyFile /tmp/mongo-keyfile`,
    );
  } else {
    runArgs.push(image, '--replSet', replicaSet, '--bind_ip_all');
  }

  const containerId = docker(runArgs);
  const deadline = Date.now() + timeoutMs;

  try {
    const mapping = docker(['port', containerId, '27017/tcp']);
    const portMatch = mapping.match(/127\.0\.0\.1:(\d+)/);
    if (!portMatch) {
      throw new Error(`Unexpected Docker port mapping: ${mapping}`);
    }
    const port = Number(portMatch[1]);
    const uri = buildReplicaSetUri({
      host: '127.0.0.1',
      port,
      replicaSet,
      username,
      password,
      authSource,
    });

    const mongoshAuthArgs = hasAuth
      ? ['-u', username, '-p', password, '--authenticationDatabase', authSource]
      : [];

    const initiateScript = `
      const opts = db.adminCommand({ getCmdLineOpts: 1 });
      const repl = opts.parsed?.replication;
      if ((repl?.replSet || repl?.replSetName) !== ${JSON.stringify(replicaSet)}) quit(2);
      try {
        if (rs.status().ok === 1) quit(0);
      } catch (e) {
        if (e.codeName === 'NotYetInitialized' || e.code === 94) {
          rs.initiate({ _id: ${JSON.stringify(replicaSet)}, members: [{ _id: 0, host: '127.0.0.1:27017' }] });
          quit(0);
        }
        throw e;
      }
      quit(1);
    `;

    await waitUntil(
      () => {
        const res = spawnSync(
          'docker',
          ['exec', containerId, 'mongosh', '--quiet', ...mongoshAuthArgs, '--eval', initiateScript],
          { encoding: 'utf8', timeout: 15000 },
        );
        return res.status === 0;
      },
      deadline,
      `MongoDB replica set ${replicaSet} initiation`,
    );

    const primaryCheckScript = `const h = db.hello(); quit(h.isWritablePrimary && h.setName === ${JSON.stringify(replicaSet)} ? 0 : 1)`;

    await waitUntil(
      () => {
        const res = spawnSync(
          'docker',
          ['exec', containerId, 'mongosh', '--quiet', ...mongoshAuthArgs, '--eval', primaryCheckScript],
          { encoding: 'utf8', timeout: 15000 },
        );
        return res.status === 0;
      },
      deadline,
      `MongoDB replica set ${replicaSet} PRIMARY`,
    );

    // Confirm host-side driver connectivity to the replica set PRIMARY.
    const { MongoClient } = require('mongodb');
    await waitUntil(
      async () => {
        const client = new MongoClient(uri, {
          serverSelectionTimeoutMS: 1000,
          connectTimeoutMS: 1000,
        });
        try {
          await client.connect();
          const hello = await client.db('admin').command({ hello: 1 });
          return (
            hello.isWritablePrimary === true && hello.setName === replicaSet
          );
        } finally {
          await client.close().catch(() => undefined);
        }
      },
      deadline,
      `host connection to MongoDB replica set ${replicaSet}`,
    );

    return {
      containerId,
      port,
      replicaSet,
      uri,
      stop: () => stopMongoReplicaSet(containerId),
    };
  } catch (error) {
    await stopMongoReplicaSet(containerId);
    throw error;
  }
}

function createMongoReplicaSetGlobalSetup(options = {}) {
  const { envVar = 'DATABASE_TEST_MONGO_URI', ...mongoOptions } = options;
  return async () => {
    const handle = await startMongoReplicaSet(mongoOptions);
    global.__JEST_MONGO_REPLICA_SET_CONTAINER__ = handle.containerId;
    process.env[envVar] = handle.uri;
  };
}

function createMongoReplicaSetGlobalTeardown() {
  return async () => {
    const containerId = global.__JEST_MONGO_REPLICA_SET_CONTAINER__;
    global.__JEST_MONGO_REPLICA_SET_CONTAINER__ = undefined;
    await stopMongoReplicaSet(containerId);
  };
}

module.exports = {
  buildReplicaSetUri,
  withDatabaseName,
  startMongoReplicaSet,
  stopMongoReplicaSet,
  createMongoReplicaSetGlobalSetup,
  createMongoReplicaSetGlobalTeardown,
};

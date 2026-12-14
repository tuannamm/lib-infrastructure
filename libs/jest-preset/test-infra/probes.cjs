'use strict';

const { spawnSync } = require('node:child_process');
const { createHash, createHmac } = require('node:crypto');
const { createRequire } = require('node:module');
const { createConnection } = require('node:net');
const path = require('node:path');
const { getSharedInfraConfig, SHARED_CONTAINERS } = require('./defaults.cjs');

let cachedMongoClient;

function resolveMongoClient() {
  if (cachedMongoClient !== undefined) return cachedMongoClient;
  try {
    ({ MongoClient: cachedMongoClient } = require('mongodb'));
    return cachedMongoClient;
  } catch {
    // Try resolving from cwd (e.g. workspace root or project root).
  }
  try {
    const cwdRequire = createRequire(path.join(process.cwd(), 'package.json'));
    ({ MongoClient: cachedMongoClient } = cwdRequire('mongodb'));
    return cachedMongoClient;
  } catch {
    cachedMongoClient = null;
    return null;
  }
}

function tcpConnectCheck(host, port, timeoutMs = 1500) {
  return new Promise((resolve) => {
    const socket = createConnection({ host, port });
    let settled = false;
    const finish = (ok) => {
      if (settled) return;
      settled = true;
      socket.destroy();
      resolve(ok);
    };
    const timer = setTimeout(() => finish(false), timeoutMs);
    socket.once('connect', () => {
      clearTimeout(timer);
      finish(true);
    });
    socket.once('error', () => {
      clearTimeout(timer);
      finish(false);
    });
  });
}

async function probeMongo(uri, replicaSet = 'rs0', timeoutMs = 1500, containerFallback) {
  const parsed = new URL(uri);
  const host = parsed.hostname || '127.0.0.1';
  const port = Number(parsed.port || 27017);
  if (!(await tcpConnectCheck(host, port, timeoutMs))) {
    return false;
  }

  const MongoClient = resolveMongoClient();
  if (MongoClient) {
    const client = new MongoClient(uri, {
      serverSelectionTimeoutMS: timeoutMs,
      connectTimeoutMS: timeoutMs,
      socketTimeoutMS: timeoutMs,
    });
    try {
      await client.connect();
      const hello = await client.db('admin').command({ hello: 1 });
      return hello.isWritablePrimary === true && hello.setName === replicaSet;
    } catch {
      return false;
    } finally {
      await client.close().catch(() => undefined);
    }
  }

  if (!containerFallback) return false;
  const script = `const h = db.hello(); quit(h.isWritablePrimary && h.setName === ${JSON.stringify(replicaSet)} ? 0 : 1)`;
  const res = spawnSync(
    'docker',
    ['exec', containerFallback, 'mongosh', '--quiet', '--eval', script],
    { encoding: 'utf8', timeout: Math.max(timeoutMs, 3000) },
  );
  return res.status === 0;
}

async function dropMongoDatabases(baseUri, dbNames, containerFallback) {
  const uniqueNames = [...new Set(dbNames.filter(Boolean))];
  if (uniqueNames.length === 0) return;

  const MongoClient = resolveMongoClient();
  if (MongoClient) {
    const client = new MongoClient(baseUri, {
      serverSelectionTimeoutMS: 5000,
      connectTimeoutMS: 5000,
    });
    try {
      await client.connect();
      for (const dbName of uniqueNames) {
        await client.db(dbName).dropDatabase();
      }
      return;
    } finally {
      await client.close().catch(() => undefined);
    }
  }

  if (!containerFallback) {
    throw new Error('Cannot drop MongoDB databases: mongodb driver not found and no container fallback');
  }
  const script = uniqueNames
    .map((name) => `db.getSiblingDB(${JSON.stringify(name)}).dropDatabase();`)
    .join('\n');
  const res = spawnSync(
    'docker',
    ['exec', containerFallback, 'mongosh', '--quiet', '--eval', script],
    { encoding: 'utf8', timeout: 15000 },
  );
  if (res.status !== 0) {
    throw new Error((res.stderr || res.stdout || 'mongosh dropDatabase failed').trim());
  }
}

function rmqAuthHeader(user, password) {
  return `Basic ${Buffer.from(`${user}:${password}`, 'utf8').toString('base64')}`;
}

async function probeRabbitMQ(amqpUri, managementUrl, user, password, timeoutMs = 1500) {
  const parsed = new URL(amqpUri);
  const host = parsed.hostname || '127.0.0.1';
  const port = Number(parsed.port || 5672);
  if (!(await tcpConnectCheck(host, port, timeoutMs))) {
    return false;
  }
  try {
    const res = await fetch(`${managementUrl.replace(/\/+$/, '')}/api/overview`, {
      headers: { authorization: rmqAuthHeader(user, password) },
      signal: AbortSignal.timeout(timeoutMs),
    });
    return res.ok;
  } catch {
    return false;
  }
}

async function createRabbitMQVhost(managementUrl, user, password, vhost, timeoutMs = 10000) {
  const base = managementUrl.replace(/\/+$/, '');
  const auth = rmqAuthHeader(user, password);
  const encodedVhost = encodeURIComponent(vhost);
  const encodedUser = encodeURIComponent(user);

  const vhostRes = await fetch(`${base}/api/vhosts/${encodedVhost}`, {
    method: 'PUT',
    headers: {
      authorization: auth,
      'content-type': 'application/json',
    },
    body: '{}',
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (vhostRes.status !== 201 && vhostRes.status !== 204) {
    const text = await vhostRes.text().catch(() => '');
    throw new Error(
      `Failed to create RabbitMQ vhost "${vhost}" (${vhostRes.status}): ${text}`,
    );
  }

  const permRes = await fetch(
    `${base}/api/permissions/${encodedVhost}/${encodedUser}`,
    {
      method: 'PUT',
      headers: {
        authorization: auth,
        'content-type': 'application/json',
      },
      body: JSON.stringify({
        configure: '.*',
        write: '.*',
        read: '.*',
      }),
      signal: AbortSignal.timeout(timeoutMs),
    },
  );
  if (permRes.status !== 201 && permRes.status !== 204) {
    const text = await permRes.text().catch(() => '');
    throw new Error(
      `Failed to grant RabbitMQ permissions on vhost "${vhost}" (${permRes.status}): ${text}`,
    );
  }
}

async function deleteRabbitMQVhost(managementUrl, user, password, vhost, timeoutMs = 10000) {
  const base = managementUrl.replace(/\/+$/, '');
  const encodedVhost = encodeURIComponent(vhost);
  const res = await fetch(`${base}/api/vhosts/${encodedVhost}`, {
    method: 'DELETE',
    headers: { authorization: rmqAuthHeader(user, password) },
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (res.status !== 200 && res.status !== 204 && res.status !== 404) {
    const text = await res.text().catch(() => '');
    throw new Error(
      `Failed to delete RabbitMQ vhost "${vhost}" (${res.status}): ${text}`,
    );
  }
}

function encodeRespCommand(args) {
  const chunks = [Buffer.from(`*${args.length}\r\n`, 'utf8')];
  for (const arg of args) {
    const buf = Buffer.isBuffer(arg) ? arg : Buffer.from(String(arg), 'utf8');
    chunks.push(Buffer.from(`$${buf.length}\r\n`, 'utf8'), buf, Buffer.from('\r\n', 'utf8'));
  }
  return Buffer.concat(chunks);
}

function parseRespBuffer(buf, offset = 0) {
  if (offset >= buf.length) return null;
  const prefix = String.fromCharCode(buf[offset]);
  const lineEnd = buf.indexOf('\r\n', offset + 1);
  if (lineEnd === -1) return null;
  const line = buf.toString('utf8', offset + 1, lineEnd);

  if (prefix === '+') {
    return { value: line, nextOffset: lineEnd + 2 };
  }
  if (prefix === '-') {
    const err = new Error(line);
    err.isRedisError = true;
    return { value: err, nextOffset: lineEnd + 2 };
  }
  if (prefix === ':') {
    return { value: Number(line), nextOffset: lineEnd + 2 };
  }
  if (prefix === '$') {
    const byteLen = Number(line);
    if (byteLen === -1) {
      return { value: null, nextOffset: lineEnd + 2 };
    }
    const bodyStart = lineEnd + 2;
    const bodyEnd = bodyStart + byteLen;
    if (buf.length < bodyEnd + 2) return null;
    return {
      value: buf.toString('utf8', bodyStart, bodyEnd),
      nextOffset: bodyEnd + 2,
    };
  }
  if (prefix === '*') {
    const count = Number(line);
    if (count === -1) {
      return { value: null, nextOffset: lineEnd + 2 };
    }
    const items = [];
    let cursor = lineEnd + 2;
    for (let i = 0; i < count; i++) {
      const parsed = parseRespBuffer(buf, cursor);
      if (!parsed) return null;
      if (parsed.value instanceof Error) return { value: parsed.value, nextOffset: parsed.nextOffset };
      items.push(parsed.value);
      cursor = parsed.nextOffset;
    }
    return { value: items, nextOffset: cursor };
  }
  throw new Error(`Unsupported RESP prefix: ${prefix}`);
}

async function withRedisConnection(redisUri, timeoutMs, fn) {
  const parsed = new URL(redisUri);
  const host = parsed.hostname || '127.0.0.1';
  const port = Number(parsed.port || 6379);
  const username = parsed.username ? decodeURIComponent(parsed.username) : '';
  const password = parsed.password ? decodeURIComponent(parsed.password) : '';
  const dbPath = parsed.pathname.replace(/^\/+/, '');
  const dbIndex = dbPath && /^\d+$/.test(dbPath) ? Number(dbPath) : null;

  const socket = createConnection({ host, port });
  let buffer = Buffer.alloc(0);
  const waiters = [];

  const rejectAll = (err) => {
    while (waiters.length > 0) {
      waiters.shift().reject(err);
    }
  };

  socket.on('data', (chunk) => {
    buffer = Buffer.concat([buffer, chunk]);
    while (waiters.length > 0) {
      let parsedReply;
      try {
        parsedReply = parseRespBuffer(buffer, 0);
      } catch (err) {
        rejectAll(err);
        socket.destroy();
        return;
      }
      if (!parsedReply) break;
      buffer = buffer.subarray(parsedReply.nextOffset);
      const waiter = waiters.shift();
      if (parsedReply.value instanceof Error) {
        waiter.reject(parsedReply.value);
      } else {
        waiter.resolve(parsedReply.value);
      }
    }
  });
  socket.on('error', rejectAll);
  socket.on('close', () => rejectAll(new Error('Redis socket closed')));

  const command = (args) =>
    new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = waiters.indexOf(entry);
        if (idx >= 0) waiters.splice(idx, 1);
        reject(new Error(`Redis ${args[0]} timeout`));
      }, timeoutMs);
      const entry = {
        resolve: (val) => {
          clearTimeout(timer);
          resolve(val);
        },
        reject: (err) => {
          clearTimeout(timer);
          reject(err);
        },
      };
      waiters.push(entry);
      socket.write(encodeRespCommand(args));
    });

  try {
    await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        reject(new Error('Redis connect timeout'));
      }, timeoutMs);
      socket.once('connect', () => {
        clearTimeout(timer);
        resolve();
      });
      socket.once('error', (err) => {
        clearTimeout(timer);
        reject(err);
      });
    });
    if (password) {
      await command(username ? ['AUTH', username, password] : ['AUTH', password]);
    }
    if (dbIndex !== null && dbIndex > 0) {
      await command(['SELECT', String(dbIndex)]);
    }
    return await fn(command);
  } finally {
    socket.destroy();
  }
}

async function probeRedis(redisUri, timeoutMs = 1500) {
  try {
    const pong = await withRedisConnection(redisUri, timeoutMs, (cmd) =>
      cmd(['PING']),
    );
    return pong === 'PONG';
  } catch {
    return false;
  }
}

async function deleteRedisPrefix(redisUri, keyPrefix, timeoutMs = 10000) {
  if (!keyPrefix) return 0;
  let deleted = 0;
  await withRedisConnection(redisUri, timeoutMs, async (cmd) => {
    let cursor = '0';
    do {
      const reply = await cmd([
        'SCAN',
        cursor,
        'MATCH',
        `${keyPrefix}*`,
        'COUNT',
        '500',
      ]);
      cursor = String(reply[0]);
      const keys = Array.isArray(reply[1]) ? reply[1] : [];
      if (keys.length > 0) {
        deleted += Number(await cmd(['UNLINK', ...keys]));
      }
    } while (cursor !== '0');
  });
  return deleted;
}

async function probeKeycloak(keycloakUrl, timeoutMs = 1500) {
  try {
    const res = await fetch(
      `${keycloakUrl.replace(/\/+$/, '')}/realms/master/.well-known/openid-configuration`,
      { signal: AbortSignal.timeout(timeoutMs) },
    );
    return res.ok;
  } catch {
    return false;
  }
}

async function deleteKeycloakRealms(
  keycloakUrl,
  adminUser,
  adminPassword,
  realms,
  timeoutMs = 15000,
) {
  const uniqueRealms = [...new Set(realms.filter(Boolean))];
  if (uniqueRealms.length === 0) return;

  const base = keycloakUrl.replace(/\/+$/, '');
  const tokenRes = await fetch(
    `${base}/realms/master/protocol/openid-connect/token`,
    {
      method: 'POST',
      headers: { 'content-type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({
        client_id: 'admin-cli',
        grant_type: 'password',
        username: adminUser,
        password: adminPassword,
      }),
      signal: AbortSignal.timeout(timeoutMs),
    },
  );
  if (!tokenRes.ok) {
    throw new Error(`Keycloak admin login failed (${tokenRes.status})`);
  }
  const { access_token: token } = await tokenRes.json();

  for (const realm of uniqueRealms) {
    const res = await fetch(`${base}/admin/realms/${encodeURIComponent(realm)}`, {
      method: 'DELETE',
      headers: { authorization: `Bearer ${token}` },
      signal: AbortSignal.timeout(timeoutMs),
    });
    if (!res.ok && res.status !== 404) {
      throw new Error(`Failed to delete Keycloak realm "${realm}" (${res.status})`);
    }
  }
}

async function probeCentrifugo(httpUrl, timeoutMs = 1500) {
  try {
    const res = await fetch(`${httpUrl.replace(/\/+$/, '')}/health`, {
      signal: AbortSignal.timeout(timeoutMs),
    });
    return res.ok;
  } catch {
    return false;
  }
}

async function removeCentrifugoHistories(
  apiUrl,
  apiKey,
  channels,
  timeoutMs = 5000,
) {
  const uniqueChannels = [...new Set(channels.filter(Boolean))];
  if (uniqueChannels.length === 0) return;
  const endpoint = `${apiUrl.replace(/\/+$/, '')}/history_remove`;
  await Promise.all(
    uniqueChannels.map(async (channel) => {
      const response = await fetch(endpoint, {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            'x-api-key': apiKey,
          },
          body: JSON.stringify({ channel }),
          signal: AbortSignal.timeout(timeoutMs),
      });
      if (!response.ok) throw new Error(`Centrifugo history removal HTTP ${response.status}`);
      const result = await response.json();
      if (result.error || !result.result || typeof result.result !== 'object') {
        throw new Error(`Centrifugo history removal failed${result.error?.code ? ` (code ${result.error.code})` : ''}`);
      }
    }),
  );
}

function signCentrifugoClientToken(hmacSecret, sub, options = {}) {
  if (typeof sub !== 'string' || !sub) {
    throw new Error('Centrifugo client token sub must be a non-empty string');
  }
  const ttlSeconds = options.ttlSeconds ?? 300;
  const now = Math.floor(Date.now() / 1000);
  const header = Buffer.from(
    JSON.stringify({ alg: 'HS256', typ: 'JWT' }),
  ).toString('base64url');
  const payloadObj = {
    sub,
    iat: now,
    exp: now + ttlSeconds,
  };
  if (Array.isArray(options.channels) && options.channels.length > 0) {
    payloadObj.channels = [...options.channels];
  }
  const payload = Buffer.from(JSON.stringify(payloadObj)).toString('base64url');
  const sig = createHmac('sha256', hmacSecret)
    .update(`${header}.${payload}`)
    .digest('base64url');
  return `${header}.${payload}.${sig}`;
}

const EMPTY_SHA256 =
  'e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855';

function rfc3986Encode(value) {
  return encodeURIComponent(String(value)).replace(
    /[!'()*]/g,
    (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`,
  );
}

function encodeS3Path(pathname) {
  return (pathname || '/')
    .split('/')
    .map((segment) => rfc3986Encode(decodeURIComponent(segment)))
    .join('/');
}

function hmacSha256(key, data) {
  return createHmac('sha256', key).update(data).digest();
}

function sha256Hex(data) {
  return createHash('sha256').update(data).digest('hex');
}

function signS3Request({
  method,
  url,
  accessKey,
  secretKey,
  region = 'us-east-1',
  payloadHash = EMPTY_SHA256,
  now = new Date(),
}) {
  const parsed = new URL(url);
  const amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
  const dateStamp = amzDate.slice(0, 8);
  const canonicalUri = encodeS3Path(parsed.pathname);
  const queryPairs = [];
  for (const [k, v] of parsed.searchParams.entries()) {
    queryPairs.push([rfc3986Encode(k), rfc3986Encode(v)]);
  }
  queryPairs.sort((a, b) =>
    a[0] === b[0]
      ? a[1] < b[1]
        ? -1
        : a[1] > b[1]
          ? 1
          : 0
      : a[0] < b[0]
        ? -1
        : 1,
  );
  const canonicalQuery = queryPairs.map(([k, v]) => `${k}=${v}`).join('&');
  const canonicalHeaders =
    `host:${parsed.host}\n` +
    `x-amz-content-sha256:${payloadHash}\n` +
    `x-amz-date:${amzDate}\n`;
  const signedHeaders = 'host;x-amz-content-sha256;x-amz-date';
  const canonicalRequest = [
    method.toUpperCase(),
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    payloadHash,
  ].join('\n');
  const credentialScope = `${dateStamp}/${region}/s3/aws4_request`;
  const stringToSign = [
    'AWS4-HMAC-SHA256',
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest),
  ].join('\n');
  const kDate = hmacSha256(`AWS4${secretKey}`, dateStamp);
  const kRegion = hmacSha256(kDate, region);
  const kService = hmacSha256(kRegion, 's3');
  const kSigning = hmacSha256(kService, 'aws4_request');
  const signature = hmacSha256(kSigning, stringToSign).toString('hex');

  return {
    'x-amz-content-sha256': payloadHash,
    'x-amz-date': amzDate,
    authorization: `AWS4-HMAC-SHA256 Credential=${accessKey}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`,
  };
}

function s3Fetch(
  endpoint,
  pathAndQuery,
  { method = 'GET', accessKey, secretKey, region = 'us-east-1', timeoutMs = 10_000 },
) {
  const base = endpoint.replace(/\/+$/, '');
  const suffix = pathAndQuery.startsWith('/') ? pathAndQuery : `/${pathAndQuery}`;
  const url = `${base}${suffix}`;
  const headers = signS3Request({ method, url, accessKey, secretKey, region });
  return fetch(url, {
    method,
    headers,
    signal: AbortSignal.timeout(timeoutMs),
  });
}

async function probeMinio(endpoint, timeoutMs = 1500) {
  try {
    const res = await fetch(`${endpoint.replace(/\/+$/, '')}/minio/health/live`, {
      signal: AbortSignal.timeout(timeoutMs),
    });
    return res.ok;
  } catch {
    return false;
  }
}

async function createMinioBucket(
  endpoint,
  accessKey,
  secretKey,
  region,
  bucket,
  timeoutMs = 10_000,
) {
  const res = await s3Fetch(endpoint, `/${rfc3986Encode(bucket)}`, {
    method: 'PUT',
    accessKey,
    secretKey,
    region,
    timeoutMs,
  });
  if (res.status === 200 || res.status === 204) return;
  const text = await res.text().catch(() => '');
  if (
    res.status === 409 &&
    (text.includes('BucketAlreadyOwnedByYou') ||
      text.includes('BucketAlreadyExists'))
  ) {
    return;
  }
  throw new Error(
    `Failed to create MinIO bucket "${bucket}" (${res.status}): ${text}`,
  );
}

function decodeXmlEntities(value) {
  return String(value)
    .replace(/&#x([0-9a-fA-F]+);/g, (_, hex) =>
      String.fromCodePoint(parseInt(hex, 16)),
    )
    .replace(/&#(\d+);/g, (_, dec) => String.fromCodePoint(parseInt(dec, 10)))
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&apos;/g, "'")
    .replace(/&amp;/g, '&');
}

function parseListObjectsV2Xml(xml) {
  const keys = [];
  for (const match of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
    const keyMatch = match[1].match(/<Key>([\s\S]*?)<\/Key>/);
    if (keyMatch) {
      keys.push(decodeXmlEntities(keyMatch[1]));
    }
  }
  const isTruncated = /<IsTruncated>\s*true\s*<\/IsTruncated>/i.test(xml);
  const tokenMatch = xml.match(
    /<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/,
  );
  return {
    keys,
    isTruncated,
    nextContinuationToken: tokenMatch ? decodeXmlEntities(tokenMatch[1]) : null,
  };
}

async function deleteMinioBuckets(
  endpoint,
  accessKey,
  secretKey,
  region,
  buckets,
  timeoutMs = 15_000,
) {
  const uniqueBuckets = [...new Set((buckets || []).filter(Boolean))];
  for (const bucket of uniqueBuckets) {
    const encodedBucket = rfc3986Encode(bucket);
    let continuationToken = null;
    let missing = false;
    do {
      const query = continuationToken
        ? `?list-type=2&continuation-token=${rfc3986Encode(continuationToken)}`
        : '?list-type=2';
      const listRes = await s3Fetch(endpoint, `/${encodedBucket}${query}`, {
        method: 'GET',
        accessKey,
        secretKey,
        region,
        timeoutMs,
      });
      if (listRes.status === 404) {
        missing = true;
        break;
      }
      if (!listRes.ok) {
        const text = await listRes.text().catch(() => '');
        throw new Error(
          `Failed to list MinIO bucket "${bucket}" (${listRes.status}): ${text}`,
        );
      }
      const parsed = parseListObjectsV2Xml(await listRes.text());
      for (let i = 0; i < parsed.keys.length; i += 20) {
        const chunk = parsed.keys.slice(i, i + 20);
        await Promise.all(
          chunk.map(async (key) => {
            const encodedKey = key.split('/').map(rfc3986Encode).join('/');
            const delRes = await s3Fetch(
              endpoint,
              `/${encodedBucket}/${encodedKey}`,
              {
                method: 'DELETE',
                accessKey,
                secretKey,
                region,
                timeoutMs,
              },
            );
            if (!delRes.ok && delRes.status !== 404) {
              const text = await delRes.text().catch(() => '');
              throw new Error(
                `Failed to delete MinIO object "${bucket}/${key}" (${delRes.status}): ${text}`,
              );
            }
          }),
        );
      }
      continuationToken = parsed.isTruncated ? parsed.nextContinuationToken : null;
    } while (continuationToken);

    if (missing) continue;
    const delBucketRes = await s3Fetch(endpoint, `/${encodedBucket}`, {
      method: 'DELETE',
      accessKey,
      secretKey,
      region,
      timeoutMs,
    });
    if (!delBucketRes.ok && delBucketRes.status !== 404) {
      const text = await delBucketRes.text().catch(() => '');
      throw new Error(
        `Failed to delete MinIO bucket "${bucket}" (${delBucketRes.status}): ${text}`,
      );
    }
  }
}

async function isSharedServiceReady(
  service,
  config = getSharedInfraConfig(),
  timeoutMs = 1500,
) {
  switch (service) {
    case 'mongo':
      return probeMongo(
        config.mongoUri,
        config.mongoReplicaSet,
        timeoutMs,
        SHARED_CONTAINERS.mongo,
      );
    case 'rabbitmq':
      return probeRabbitMQ(
        config.rabbitmqUri,
        config.rabbitmqManagementUrl,
        config.rabbitmqUser,
        config.rabbitmqPassword,
        timeoutMs,
      );
    case 'redis':
      return probeRedis(config.redisUri, timeoutMs);
    case 'keycloak':
      return probeKeycloak(config.keycloakUrl, timeoutMs);
    case 'centrifugo':
      return probeCentrifugo(config.centrifugoHttpUrl, timeoutMs);
    case 'minio':
      return probeMinio(config.minioEndpoint, timeoutMs);
    default:
      throw new Error(`Unknown test infrastructure service: ${String(service)}`);
  }
}

module.exports = {
  tcpConnectCheck,
  probeMongo,
  dropMongoDatabases,
  probeRabbitMQ,
  createRabbitMQVhost,
  deleteRabbitMQVhost,
  encodeRespCommand,
  parseRespBuffer,
  withRedisConnection,
  probeRedis,
  deleteRedisPrefix,
  probeKeycloak,
  deleteKeycloakRealms,
  probeCentrifugo,
  removeCentrifugoHistories,
  signCentrifugoClientToken,
  rfc3986Encode,
  signS3Request,
  probeMinio,
  createMinioBucket,
  deleteMinioBuckets,
  parseListObjectsV2Xml,
  isSharedServiceReady,
};

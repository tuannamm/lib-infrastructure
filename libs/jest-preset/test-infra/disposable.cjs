'use strict';

const { execFileSync, spawnSync } = require('node:child_process');
const { DEFAULT_MINIO_IMAGE } = require('./defaults.cjs');
const {
  probeCentrifugo,
  probeKeycloak,
  probeMinio,
  probeMongo,
  probeRabbitMQ,
  probeRedis,
} = require('./probes.cjs');

const delay = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function docker(args, timeoutMs = 120_000) {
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

function removeDisposableResources(containerIds, networkName) {
  for (const id of [...(containerIds || [])].reverse()) {
    try {
      execFileSync('docker', ['rm', '--force', id], {
        stdio: 'pipe',
        timeout: 15_000,
      });
    } catch {
      // Container may already be removed (--rm).
    }
  }
  if (networkName) {
    try {
      execFileSync('docker', ['network', 'rm', networkName], {
        stdio: 'pipe',
        timeout: 15_000,
      });
    } catch {
      // Network may already be removed.
    }
  }
}

async function waitUntil(check, deadline, label) {
  let lastError;
  while (Date.now() < deadline) {
    try {
      if (await check()) return;
    } catch (error) {
      lastError = error;
    }
    await delay(250);
  }
  const detail = lastError instanceof Error ? `: ${lastError.message}` : '';
  throw new Error(`Timed out waiting for ${label}${detail}`);
}

function getPublishedPort(containerId, containerPort) {
  const mapping = docker(['port', containerId, `${containerPort}/tcp`]);
  const match = mapping.match(/127\.0\.0\.1:(\d+)/) || mapping.match(/:(\d+)\s*$/);
  if (!match) {
    throw new Error(`Unexpected Docker port mapping for ${containerPort}: ${mapping}`);
  }
  return Number(match[1]);
}

async function startDisposableServices(neededServices, options, scopeId, label) {
  const needed = new Set(neededServices);
  const containerPrefix = process.env.PMTEST_CONTAINER_PREFIX || 'pmtest-disp';
  if (!/^[a-zA-Z0-9][a-zA-Z0-9_.-]*$/.test(containerPrefix)) throw new Error('Invalid PMTEST_CONTAINER_PREFIX');
  const timeoutMs = options.timeoutMs ?? 120_000;
  const deadline = Date.now() + timeoutMs;
  const containerIds = [];
  let networkName = null;
  const results = {};

  const needNetwork = needed.has('centrifugo');
  const needRedisForCentrifugo = needed.has('centrifugo');
  const needRedis = needed.has('redis') || needRedisForCentrifugo;

  try {
    if (needNetwork) {
      networkName = `${containerPrefix}-${scopeId}`;
      docker(['network', 'create', '--label', 'pmtest.owner=pmtest-scope-v1', '--label', `pmtest.scope=${scopeId}`, networkName]);
    }

    let redisContainerName = null;

    const tasks = [];

    if (needed.has('mongo')) {
      tasks.push(
        (async () => {
          const image = options.mongo?.image || 'mongo:7';
          const replicaSet = options.mongo?.replicaSet || 'rs0';
          const name = `${containerPrefix}-${scopeId}-mongo`;
          const id = docker([
            'run',
            '--detach',
            '--rm',
            '--name',
            name,
            '--label',
            `ao.session=${label}`,
            '--label',
            `pmtest.scope=${scopeId}`,
            '--label', 'pmtest.owner=pmtest-scope-v1',
            '--publish',
            '127.0.0.1::27017',
            image,
            '--replSet',
            replicaSet,
            '--bind_ip_all',
          ]);
          containerIds.push(id);
          const port = getPublishedPort(id, 27017);
          const baseUri = `mongodb://127.0.0.1:${port}/?replicaSet=${encodeURIComponent(replicaSet)}&directConnection=true`;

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
            () =>
              spawnSync(
                'docker',
                ['exec', id, 'mongosh', '--quiet', '--eval', initiateScript],
                { encoding: 'utf8', timeout: 15_000 },
              ).status === 0,
            deadline,
            'disposable MongoDB rs0 initiation',
          );
          await waitUntil(
            () => probeMongo(baseUri, replicaSet, 2000, id),
            deadline,
            'disposable MongoDB primary',
          );
          results.mongo = { containerId: id, baseUri, replicaSet };
        })(),
      );
    }

    if (needed.has('rabbitmq')) {
      tasks.push(
        (async () => {
          const name = `${containerPrefix}-${scopeId}-rmq`;
          const id = docker([
            'run',
            '--detach',
            '--rm',
            '--name',
            name,
            '--label',
            `ao.session=${label}`,
            '--label',
            `pmtest.scope=${scopeId}`,
            '--label', 'pmtest.owner=pmtest-scope-v1',
            '--env',
            'RABBITMQ_DEFAULT_USER=guest',
            '--env',
            'RABBITMQ_DEFAULT_PASS=guest',
            '--env',
            'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=-rabbit dead_letter_worker_publisher_confirm_timeout 1000',
            '--publish',
            '127.0.0.1::5672',
            '--publish',
            '127.0.0.1::15672',
            'rabbitmq:3.13-management',
          ]);
          containerIds.push(id);
          const amqpPort = getPublishedPort(id, 5672);
          const mgmtPort = getPublishedPort(id, 15672);
          const baseUri = `amqp://guest:guest@127.0.0.1:${amqpPort}`;
          const managementUrl = `http://127.0.0.1:${mgmtPort}`;
          await waitUntil(
            () => probeRabbitMQ(baseUri, managementUrl, 'guest', 'guest', 2000),
            deadline,
            'disposable RabbitMQ',
          );
          results.rabbitmq = {
            containerId: id,
            baseUri,
            managementUrl,
            user: 'guest',
            password: 'guest',
          };
        })(),
      );
    }

    if (needRedis) {
      tasks.push(
        (async () => {
          redisContainerName = `${containerPrefix}-${scopeId}-redis`;
          const args = [
            'run',
            '--detach',
            '--rm',
            '--name',
            redisContainerName,
            '--label',
            `ao.session=${label}`,
            '--label',
            `pmtest.scope=${scopeId}`,
            '--label', 'pmtest.owner=pmtest-scope-v1',
            '--publish',
            '127.0.0.1::6379',
          ];
          if (networkName) {
            args.push('--network', networkName);
          }
          args.push('redis:7.4-alpine', 'redis-server', '--save', '', '--appendonly', 'no');
          const id = docker(args);
          containerIds.push(id);
          const port = getPublishedPort(id, 6379);
          const uri = `redis://127.0.0.1:${port}`;
          await waitUntil(
            () => probeRedis(uri, 1500),
            deadline,
            'disposable Redis',
          );
          if (needed.has('redis')) {
            results.redis = { containerId: id, uri };
          }
        })(),
      );
    }

    if (needed.has('keycloak')) {
      tasks.push(
        (async () => {
          const kcName = `${containerPrefix}-${scopeId}-kc`;
          const args = [
            'run',
            '--detach',
            '--rm',
            '--name',
            kcName,
            '--label',
            `ao.session=${label}`,
            '--label',
            `pmtest.scope=${scopeId}`,
            '--label', 'pmtest.owner=pmtest-scope-v1',
            '--publish',
            '127.0.0.1::8080',
            '--env',
            'KC_BOOTSTRAP_ADMIN_USERNAME=admin',
            '--env',
            'KC_BOOTSTRAP_ADMIN_PASSWORD=admin',
            '--env',
            'KC_HTTP_ENABLED=true',
            '--env',
            'KC_HOSTNAME_STRICT=false',
          ];
          if (networkName) {
            args.push('--network', networkName);
          }
          args.push('quay.io/keycloak/keycloak:26.0', 'start-dev');
          const id = docker(args);
          containerIds.push(id);
          const port = getPublishedPort(id, 8080);
          const url = `http://127.0.0.1:${port}`;
          await waitUntil(
            () => probeKeycloak(url, 2000),
            deadline,
            'disposable Keycloak',
          );
          results.keycloak = {
            containerId: id,
            url,
            adminUser: 'admin',
            adminPassword: 'admin',
          };
        })(),
      );
    }

    if (needed.has('minio')) {
      tasks.push(
        (async () => {
          const cfg = options.minio || {};
          const image = cfg.image || process.env.MINIO_IMAGE || DEFAULT_MINIO_IMAGE;
          const accessKey = cfg.accessKey || 'pmtest-minio';
          const secretKey = cfg.secretKey || 'pmtest-minio-secret';
          const region = cfg.region || 'us-east-1';
          const name = `${containerPrefix}-${scopeId}-minio`;
          const id = docker([
            'run',
            '--detach',
            '--rm',
            '--name',
            name,
            '--label',
            `ao.session=${label}`,
            '--label',
            `pmtest.scope=${scopeId}`,
            '--label',
            'pmtest.owner=pmtest-scope-v1',
            '--publish',
            '127.0.0.1::9000',
            '--env',
            `MINIO_ROOT_USER=${accessKey}`,
            '--env',
            `MINIO_ROOT_PASSWORD=${secretKey}`,
            '--env',
            'MINIO_API_CORS_ALLOW_ORIGIN=*',
            image,
            'server',
            '/data',
          ]);
          containerIds.push(id);
          const port = getPublishedPort(id, 9000);
          const endpoint = `http://127.0.0.1:${port}`;
          await waitUntil(
            () => probeMinio(endpoint, 1500),
            deadline,
            'disposable MinIO',
          );
          results.minio = {
            containerId: id,
            endpoint,
            accessKey,
            secretKey,
            region,
          };
        })(),
      );
    }

    await Promise.all(tasks);

    if (needed.has('centrifugo')) {
      const cfg = options.centrifugo || {};
      const apiKey = cfg.apiKey || `pmtest-disp-api-${scopeId}`;
      const hmacSecret = cfg.hmacSecret || `pmtest-disp-hmac-${scopeId}`;
      const centName = `${containerPrefix}-${scopeId}-centrifugo`;
      const args = [
        'run',
        '--detach',
        '--rm',
        '--name',
        centName,
        '--network',
        networkName,
        '--add-host=host.docker.internal:host-gateway',
        '--label',
        `ao.session=${label}`,
        '--label',
        `pmtest.scope=${scopeId}`,
            '--label', 'pmtest.owner=pmtest-scope-v1',
        '--publish',
        '127.0.0.1::8000',
        '--env',
        'CENTRIFUGO_ENGINE_TYPE=redis',
        '--env',
        `CENTRIFUGO_ENGINE_REDIS_ADDRESS=redis://${redisContainerName}:6379`,
        '--env',
        `CENTRIFUGO_HTTP_API_KEY=${apiKey}`,
        '--env',
        'CENTRIFUGO_CLIENT_ALLOWED_ORIGINS=*',
        '--env',
        'CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_ALLOW_USER_LIMITED_CHANNELS=true',
        '--env',
        'CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_HISTORY_SIZE=200',
        '--env',
        'CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_HISTORY_TTL=300s',
        '--env',
        'CENTRIFUGO_CHANNEL_WITHOUT_NAMESPACE_FORCE_RECOVERY=true',
        '--env',
        'CENTRIFUGO_HEALTH_ENABLED=true',
      ];
      if (cfg.jwksUrl) {
        args.push(
          '--env',
          `CENTRIFUGO_CLIENT_TOKEN_JWKS_PUBLIC_ENDPOINT=${cfg.jwksUrl}`,
          '--env',
          `CENTRIFUGO_CLIENT_TOKEN_INSECURE_SKIP_JWKS_ENDPOINT_SAFETY_CHECK=${
            cfg.insecureSkipJwksSafetyCheck === false ? 'false' : 'true'
          }`,
        );
        if (cfg.issuer) {
          args.push('--env', `CENTRIFUGO_CLIENT_TOKEN_ISSUER=${cfg.issuer}`);
        }
        if (cfg.audience) {
          args.push('--env', `CENTRIFUGO_CLIENT_TOKEN_AUDIENCE=${cfg.audience}`);
        }
      } else {
        args.push('--env', `CENTRIFUGO_CLIENT_TOKEN_HMAC_SECRET_KEY=${hmacSecret}`);
      }
      args.push('centrifugo/centrifugo:v6.10.5');

      const id = docker(args);
      containerIds.push(id);
      const port = getPublishedPort(id, 8000);
      const httpUrl = `http://127.0.0.1:${port}`;
      await waitUntil(
        () => probeCentrifugo(httpUrl, 1500),
        deadline,
        'disposable Centrifugo',
      );
      results.centrifugo = {
        containerId: id,
        httpUrl,
        apiUrl: `${httpUrl}/api`,
        wsUrl: `ws://127.0.0.1:${port}/connection/websocket`,
        apiKey,
        hmacSecret: cfg.jwksUrl ? undefined : hmacSecret,
      };
    }

    return {
      containerIds,
      networkName,
      services: results,
    };
  } catch (error) {
    removeDisposableResources(containerIds, networkName);
    throw error;
  }
}

module.exports = {
  startDisposableServices,
  removeDisposableResources,
};

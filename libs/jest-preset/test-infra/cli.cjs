#!/usr/bin/env node
'use strict';

const { spawnSync } = require('node:child_process');
const { existsSync } = require('node:fs');
const path = require('node:path');
const { ALL_SERVICES, getSharedInfraConfig } = require('./defaults.cjs');
const { isSharedServiceReady } = require('./probes.cjs');
const { reapExpiredTestScopes } = require('./leases.cjs');

function findComposeFile() {
  if (process.env.PMTEST_COMPOSE_FILE && process.env.PMTEST_COMPOSE_FILE.trim()) {
    return path.resolve(process.env.PMTEST_COMPOSE_FILE.trim());
  }
  let dir = process.cwd();
  for (let i = 0; i < 8; i++) {
    const candidate = path.join(dir, 'docker-compose.test.yml');
    if (existsSync(candidate)) return candidate;
    const parent = path.dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  return path.resolve(__dirname, '../../../../..', 'docker-compose.test.yml');
}

function runDockerCompose(composeFile, args) {
  const result = spawnSync('docker', ['compose', '-f', composeFile, ...args], {
    stdio: 'inherit',
  });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    process.exit(result.status ?? 1);
  }
}

async function cmdUp() {
  const composeFile = findComposeFile();
  if (!existsSync(composeFile)) {
    throw new Error(`Cannot locate docker-compose.test.yml (checked ${composeFile})`);
  }
  const startedAt = Date.now();
  runDockerCompose(composeFile, ['up', '-d']);

  const config = getSharedInfraConfig();
  const timeoutMs = Number(process.env.PMTEST_UP_TIMEOUT_MS || 120_000);
  const deadline = startedAt + timeoutMs;
  const ready = new Set();

  while (Date.now() < deadline) {
    await Promise.all(
      ALL_SERVICES.filter((svc) => !ready.has(svc)).map(async (svc) => {
        if (await isSharedServiceReady(svc, config, 1500)) {
          ready.add(svc);
        }
      }),
    );
    if (ready.size === ALL_SERVICES.length) {
      const reaped = await reapExpiredTestScopes();
      console.log(`Test scope janitor removed ${reaped.removed.length} expired scope(s)`);
      const elapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
      console.log(
        `pmtest shared infra ready in ${elapsed}s ` +
          `(mongo:${config.mongoPort}, rabbitmq:${config.rabbitmqPort}/${config.rabbitmqManagementPort}, ` +
          `redis:${config.redisPort}, keycloak:${config.keycloakPort}, centrifugo:${config.centrifugoPort}, minio:${config.minioPort})`,
      );
      return;
    }
    await new Promise((resolve) => setTimeout(resolve, 500));
  }

  const pending = ALL_SERVICES.filter((svc) => !ready.has(svc));
  console.error(
    `Timed out waiting for shared test infra services: ${pending.join(', ')}`,
  );
  process.exit(1);
}

function cmdDown() {
  const composeFile = findComposeFile();
  if (!existsSync(composeFile)) {
    throw new Error(`Cannot locate docker-compose.test.yml (checked ${composeFile})`);
  }
  runDockerCompose(composeFile, ['down', '--remove-orphans', '--volumes']);
}

async function cmdStatus() {
  const config = getSharedInfraConfig();
  const states = await Promise.all(
    ALL_SERVICES.map(async (svc) => [
      svc,
      await isSharedServiceReady(svc, config, 1500),
    ]),
  );
  for (const [svc, ok] of states) {
    console.log(`${svc}: ${ok ? 'ready' : 'down'}`);
  }
  if (!states.every(([, ok]) => ok)) {
    process.exitCode = 1;
  }
}

async function main() {
  const command = process.argv[2] || 'status';
  if (command === 'up') {
    await cmdUp();
    return;
  }
  if (command === 'down') {
    cmdDown();
    return;
  }
  if (command === 'status') {
    await cmdStatus();
    return;
  }
  if (command === 'janitor') {
    console.log(JSON.stringify(await reapExpiredTestScopes()));
    return;
  }
  console.error('Usage: cli.cjs <up|down|status|janitor>');
  process.exit(2);
}

main().catch((error) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exit(1);
});

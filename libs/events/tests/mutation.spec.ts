import { test, jest } from '@jest/globals';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { join, resolve } from 'node:path';
import type { EventMutant } from './contract';

jest.setTimeout(120_000);

function resolveJestConfigArg(): string {
  const libConfig = join(__dirname, '../jest.config.cjs');
  if (existsSync(libConfig)) return libConfig;
  const { baseConfig } = require('@lib-infrastructure/jest-preset');
  return JSON.stringify({
    ...baseConfig,
    rootDir: resolve(__dirname, '..'),
  });
}

function runMutantSuite(mutant: EventMutant): Promise<{
  status: number | null;
  stdout: string;
  stderr: string;
}> {
  return new Promise((resolvePromise, rejectPromise) => {
    const env = {
      ...process.env,
      EVENTS_MUTANT: mutant,
      FORCE_COLOR: '0',
      NODE_OPTIONS: [process.env.NODE_OPTIONS, '--experimental-vm-modules']
        .filter(Boolean)
        .join(' '),
    };
    const child = spawn(
      process.execPath,
      [
        require.resolve('jest/bin/jest'),
        '--config',
        resolveJestConfigArg(),
        '--runInBand',
        '--runTestsByPath',
        join(__dirname, 'reference.spec.ts'),
        '--json',
        '--silent',
      ],
      { env },
    );
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk) => {
      stdout += String(chunk);
    });
    child.stderr.on('data', (chunk) => {
      stderr += String(chunk);
    });
    child.on('error', rejectPromise);
    child.on('close', (status) => {
      resolvePromise({ status, stdout, stderr });
    });
  });
}

const MUTANTS: ReadonlyArray<{ mutant: EventMutant; killedBy: string }> = [
  {
    mutant: 'outbox-outside-tx',
    killedBy:
      'rollback leaves neither domain write nor outbox row and skips local integration handlers',
  },
  {
    mutant: 'relay-no-lease',
    killedBy:
      'two relays concurrently publish each event exactly once with no duplicates in normal path',
  },
  {
    mutant: 'relay-skip-failed',
    killedBy:
      'broker failure stops batch, preserves per-source order, and delivers in exact order after recovery',
  },
  {
    mutant: 'allow-outside-tx',
    killedBy:
      'publish registered event outside uow.run throws EventOutsideTransactionError and writes no outbox',
  },
  {
    mutant: 'mark-before-publish',
    killedBy:
      'relay crash after broker publish before markPublished redelivers after lease expiry (at-least-once)',
  },
  {
    mutant: 'missing-ttl-index',
    killedBy: 'event_outbox has a 7-day TTL index on publishedAt',
  },
  {
    mutant: 'ignore-missing-service-name',
    killedBy: 'missing or blank SERVICE_NAME fails boot',
  },
  {
    mutant: 'allow-duplicate-event',
    killedBy:
      'duplicate (type, action, version) across two event classes fails boot',
  },
];

for (const { mutant, killedBy } of MUTANTS) {
  test(`conformance kills broken variant: ${mutant}`, async () => {
    const result = await runMutantSuite(mutant);
    assert.equal(
      result.status,
      1,
      `Expected mutant "${mutant}" to fail conformance suite.\nstderr:\n${result.stderr}`,
    );
    const report = JSON.parse(result.stdout) as {
      numFailedTests: number;
      testResults: Array<{
        assertionResults: Array<{
          status: string;
          fullName: string;
          title: string;
        }>;
      }>;
    };
    const failedNames = report.testResults.flatMap((suite) =>
      suite.assertionResults
        .filter((entry) => entry.status === 'failed')
        .map((entry) => entry.fullName),
    );
    assert.ok(
      failedNames.some((fullName) => fullName.includes(killedBy)),
      `Expected "${killedBy}" to kill "${mutant}", actual failures: ${JSON.stringify(failedNames)}`,
    );
    assert.ok(report.numFailedTests > 0);
    const shortFailed = report.testResults.flatMap((suite) =>
      suite.assertionResults
        .filter((entry) => entry.status === 'failed')
        .map((entry) => entry.title),
    );
    console.log(
      `MUTANT=${mutant} failed=${report.numFailedTests} killedBy=${JSON.stringify(shortFailed)}`,
    );
  });
}

import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const { spawnSync } = require('node:child_process');
const { join } = require('node:path');

for (const [mutant, caughtBy] of [
  ['missing-tie-breaker', 'equal values number asc: _id breaks every tie'],
  ['off-by-one', 'limit+1 boundary 7: first/after/before flags'],
  ['exclusive-anchor', 'anchor inclusive number asc: changed sort keeps anchor first'],
]) {
  test(`conformance kills ${mutant}`, () => {
    const env = { ...process.env, PAGINATION_MUTANT: mutant, FORCE_COLOR: '0' };
    const result = spawnSync(process.execPath, [require.resolve('jest/bin/jest'), '--config', join(__dirname, '../../jest.config.cjs'), '--runInBand', '--runTestsByPath', join(__dirname, 'reference.spec.ts'), '--json', '--silent'], {
      env, encoding: 'utf8', timeout: 60000, maxBuffer: 4 * 1024 * 1024,
    });
    assert.ifError(result.error);
    assert.equal(result.signal, null);
    assert.equal(result.status, 1, result.stderr);
    const report = JSON.parse(result.stdout);
    assert.ok(report.testResults.some((suite) => suite.assertionResults.some((entry) => entry.status === 'failed' && entry.fullName.includes(caughtBy))),
      `Expected ${caughtBy} to kill ${mutant}\n${result.stdout}`);
    const failed = report.numFailedTests;
    console.log(`MUTANT=${mutant} failed=${failed} caughtBy=${caughtBy}`);
    assert.ok(failed > 0);
  });
}

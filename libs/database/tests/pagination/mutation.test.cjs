const { test } = require('node:test');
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
    // A fresh runner must not inherit the parent node:test worker context.
    delete env.NODE_TEST_CONTEXT;
    const result = spawnSync(process.execPath, ['--test', '--test-reporter=tap', join(__dirname, 'reference.test.cjs')], {
      env, encoding: 'utf8', timeout: 60000, maxBuffer: 4 * 1024 * 1024,
    });
    assert.ifError(result.error);
    assert.equal(result.signal, null);
    assert.equal(result.status, 1, result.stderr);
    assert.ok(result.stdout.split('\n').some((line) => line.includes('not ok') && line.includes(caughtBy)),
      `Expected ${caughtBy} to kill ${mutant}\n${result.stdout}`);
    const failed = Number(result.stdout.match(/# fail (\d+)/)?.[1]);
    console.log(`MUTANT=${mutant} failed=${failed} caughtBy=${caughtBy}`);
    assert.ok(failed > 0);
  });
}

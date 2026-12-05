#!/usr/bin/env node
const { spawnSync } = require('node:child_process');
const vmFlag = '--experimental-vm-modules';
const existing = process.env.NODE_OPTIONS || '';
const env = { ...process.env, NODE_OPTIONS: existing.split(/\s+/).includes(vmFlag) ? existing : [existing, vmFlag].filter(Boolean).join(' ') };
const nodeFlags = [];
const jestArgs = [];
for (const arg of process.argv.slice(process.argv[1] === __filename ? 2 : 1)) {
  if (jestArgs.length === 0 && /^--inspect(?:-brk|-wait|-port)?(?:=.*)?$/.test(arg)) nodeFlags.push(arg);
  else jestArgs.push(arg);
}
const result = spawnSync(process.execPath, [...nodeFlags, require.resolve('jest/bin/jest'), ...jestArgs], { stdio: 'inherit', env });
if (result.error) throw result.error;
process.exitCode = result.status ?? 1;

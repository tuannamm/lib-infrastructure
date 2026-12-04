const { spawnSync } = require('node:child_process');
const { join } = require('node:path');
const mongoose = require('mongoose');

function docker(args) {
  const result = spawnSync('docker', args, { encoding: 'utf8', timeout: 120000 });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(result.stderr || `docker ${args[0]} failed`);
  return result.stdout.trim();
}

async function main() {
  const session = process.env.AO_SESSION_ID;
  if (!session) throw new Error('AO_SESSION_ID is required to label the isolated container');
  const mode = process.argv[2];
  if (!['conformance', 'fixture'].includes(mode)) throw new Error('Expected conformance or fixture');
  let container;
  const cleanup = () => {
    if (container) {
      const current = container; container = undefined;
      docker(['rm', '--force', current]);
    }
  };
  const interrupt = () => { try { cleanup(); } finally { process.exit(130); } };
  process.once('SIGINT', interrupt); process.once('SIGTERM', interrupt);
  try {
    container = docker(['run', '--detach', '--rm', '--label', `ao.session=${session}`,
      '--publish', '127.0.0.1::27017', '--env', 'MONGO_INITDB_ROOT_USERNAME=admin',
      '--env', 'MONGO_INITDB_ROOT_PASSWORD=admin123', 'mongo:7']);
    const mapping = docker(['port', container, '27017/tcp']);
    const port = mapping.match(/127\.0\.0\.1:(\d+)/)?.[1];
    if (!port) throw new Error(`Unexpected Docker port mapping: ${mapping}`);
    const uri = `mongodb://admin:admin123@127.0.0.1:${port}/?authSource=admin`;
    const deadline = Date.now() + 30000;
    for (;;) {
      const connection = mongoose.createConnection(uri, { serverSelectionTimeoutMS: 500, connectTimeoutMS: 500 });
      try { await connection.asPromise(); await connection.db.command({ ping: 1 }); break; }
      catch (error) { if (Date.now() >= deadline) throw error; }
      finally { await connection.close(); }
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
    const file = mode === 'fixture' ? 'mongo-fixture.test.cjs' : 'mongo.test.cjs';
    const result = spawnSync(process.execPath, ['--test', join(__dirname, file)], {
      stdio: 'inherit', env: { ...process.env, DATABASE_TEST_MONGO_URI: uri }, timeout: 600000,
    });
    if (result.error) throw result.error;
    process.exitCode = result.status ?? 1;
  } finally {
    cleanup(); process.removeListener('SIGINT', interrupt); process.removeListener('SIGTERM', interrupt);
  }
}
main().catch((error) => { console.error(error.message); process.exitCode = 1; });

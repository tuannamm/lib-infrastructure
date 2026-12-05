const { spawnSync } = require('node:child_process');
const mongoose = require('mongoose');
function docker(args) {
  const result = spawnSync('docker', args, { encoding: 'utf8', timeout: 120000 });
  if (result.error) throw result.error;
  if (result.status !== 0) throw new Error(result.stderr || `docker ${args[0]} failed`);
  return result.stdout.trim();
}
module.exports = async () => {
  const session = process.env.AO_SESSION_ID || `jest-${process.pid}`;
  const container = docker(['run', '--detach', '--rm', '--label', `ao.session=${session}`,
    '--publish', '127.0.0.1::27017', '--env', 'MONGO_INITDB_ROOT_USERNAME=admin',
    '--env', 'MONGO_INITDB_ROOT_PASSWORD=admin123', 'mongo:7']);
  global.__JEST_MONGO_CONTAINER__ = container;
  try {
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
    process.env.DATABASE_TEST_MONGO_URI = uri;
  } catch (error) {
    docker(['rm', '--force', container]);
    global.__JEST_MONGO_CONTAINER__ = undefined;
    throw error;
  }
};

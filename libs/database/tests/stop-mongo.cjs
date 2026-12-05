const { execFileSync } = require('node:child_process');
module.exports = async () => {
  if (global.__JEST_MONGO_CONTAINER__) {
    execFileSync('docker', ['rm', '--force', global.__JEST_MONGO_CONTAINER__], { stdio: 'pipe' });
    global.__JEST_MONGO_CONTAINER__ = undefined;
  }
};

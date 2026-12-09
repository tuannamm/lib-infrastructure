'use strict';

module.exports = async () => {
  const infra = global.__PMTEST_DATABASE_INFRA__;
  global.__PMTEST_DATABASE_INFRA__ = undefined;
  if (infra) {
    await infra.cleanup();
  }
};

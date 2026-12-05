import { infrastructureCore } from './infrastructure-core';

describe('infrastructureCore', () => {
  it('returns the infrastructure package identifier', () => {
    expect(infrastructureCore()).toBe('infrastructure-core');
  });
});

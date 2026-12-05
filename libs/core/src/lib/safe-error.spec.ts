import {
  SAFE_ERROR_REASONS,
  toSafeErrorSummary,
} from '../index';

describe('toSafeErrorSummary (shared allowlist summarizer)', () => {
  it('never includes free-text message, stack, or cause for foreign errors', () => {
    const cause = new Error('password=ev4-cause-secret');
    const err = Object.assign(
      new Error('{"password":\n"ev4-nl-secret"} Cookie: sid=a; rm=b'),
      {
        name: 'MongoNetworkError',
        code: 'ECONNRESET',
        cause,
      },
    );

    const summary = toSafeErrorSummary(err);

    expect(Object.hasOwn(summary, 'message')).toBe(false);
    expect(Object.hasOwn(summary, 'stack')).toBe(false);
    expect(Object.hasOwn(summary, 'cause')).toBe(false);
    expect(summary).toEqual({
      name: 'MongoNetworkError',
      code: 'ECONNRESET',
      category: 'broker_unavailable',
      fingerprint: expect.stringMatching(/^[0-9a-f]{16}$/),
    });
    const serialized = JSON.stringify(summary);
    expect(serialized).not.toContain('ev4-nl-secret');
    expect(serialized).not.toContain('ev4-cause-secret');
    expect(serialized).not.toContain('sid=a');
  });

  it('collapses unknown and identifier-shaped secret names/codes (ev4_private_note, s7pass) to Error / UNKNOWN', () => {
    class ev4_private_note extends Error {}
    const customClassErr = Object.assign(new ev4_private_note('secret'), {
      code: 's7pass',
    });
    const namedErr = Object.assign(new Error('secret'), {
      name: 'ev4_private_note',
      code: 'ev4_private_note',
    });
    const s7NamedErr = Object.assign(new Error('secret'), {
      name: 's7pass',
      code: 'custom_tenant_key_42',
    });

    for (const err of [customClassErr, namedErr, s7NamedErr]) {
      const summary = toSafeErrorSummary(err);
      expect(summary.name).toBe('Error');
      expect(summary.code).toBe('UNKNOWN');
      const serialized = JSON.stringify(summary);
      expect(serialized).not.toContain('ev4_private_note');
      expect(serialized).not.toContain('s7pass');
      expect(serialized).not.toContain('custom_tenant_key_42');
    }
  });

  it('allows explicit allowlisted driver/Node/own names and numeric or allowlisted codes', () => {
    const knownCases: Array<{
      err: unknown;
      name: string;
      code: string | number;
      category: string;
    }> = [
      {
        err: Object.assign(new Error('x'), { name: 'MongoServerError', code: 11000 }),
        name: 'MongoServerError',
        code: 11000,
        category: 'unknown',
      },
      {
        err: Object.assign(new Error('x'), { name: 'MongoServerSelectionError' }),
        name: 'MongoServerSelectionError',
        code: 'UNKNOWN',
        category: 'broker_unavailable',
      },
      {
        err: Object.assign(new Error('x'), { name: 'TimeoutError', code: 'ETIMEDOUT' }),
        name: 'TimeoutError',
        code: 'ETIMEDOUT',
        category: 'timeout',
      },
      {
        err: Object.assign(new Error('x'), { name: 'IllegalOperationError', replyCode: 404 }),
        name: 'IllegalOperationError',
        code: 404,
        category: 'channel_closed',
      },
      {
        err: Object.assign(new Error('x'), { code: 'ECONNREFUSED' }),
        name: 'Error',
        code: 'ECONNREFUSED',
        category: 'broker_unavailable',
      },
      {
        err: Object.assign(new Error('x'), { code: 'EPIPE' }),
        name: 'Error',
        code: 'EPIPE',
        category: 'broker_unavailable',
      },
      {
        err: Object.assign(new Error('x'), { code: 'ENOTFOUND' }),
        name: 'Error',
        code: 'ENOTFOUND',
        category: 'broker_unavailable',
      },
    ];

    for (const c of knownCases) {
      const summary = toSafeErrorSummary(c.err);
      expect(summary.name).toBe(c.name);
      expect(summary.code).toBe(c.code);
      expect(summary.category).toBe(c.category);
    }
  });

  it('maps ALL own error classes to every SAFE_ERROR_REASONS enum value and NEVER persists free-text message', () => {
    const ownCases: Array<{
      name: string;
      code?: string;
      expectedReason: string;
      expectedCode: string;
    }> = [
      {
        name: 'EventOutsideTransactionError',
        expectedReason: SAFE_ERROR_REASONS.EVENT_OUTSIDE_TRANSACTION,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'EventValidationError',
        expectedReason: SAFE_ERROR_REASONS.EVENT_VALIDATION_FAILED,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'EventNotRegisteredError',
        expectedReason: SAFE_ERROR_REASONS.EVENT_NOT_REGISTERED,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'OutboxLeaseLostError',
        expectedReason: SAFE_ERROR_REASONS.OUTBOX_LEASE_LOST,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'DatabaseError',
        code: 'DEPENDENCY_UNAVAILABLE',
        expectedReason: SAFE_ERROR_REASONS.DATABASE_UNAVAILABLE,
        expectedCode: 'DEPENDENCY_UNAVAILABLE',
      },
      {
        name: 'DatabaseValidationError',
        code: 'VALIDATION_ERROR',
        expectedReason: SAFE_ERROR_REASONS.DATABASE_VALIDATION_FAILED,
        expectedCode: 'VALIDATION_ERROR',
      },
      {
        name: 'DatabaseConflictError',
        code: 'DATABASE_CONFLICT',
        expectedReason: SAFE_ERROR_REASONS.DATABASE_CONFLICT,
        expectedCode: 'DATABASE_CONFLICT',
      },
      {
        name: 'GatewayInputError',
        expectedReason: SAFE_ERROR_REASONS.GATEWAY_INPUT_INVALID,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'KeycloakError',
        expectedReason: SAFE_ERROR_REASONS.KEYCLOAK_ERROR,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'PaginationError',
        expectedReason: SAFE_ERROR_REASONS.PAGINATION_ERROR,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'HealthConfigError',
        expectedReason: SAFE_ERROR_REASONS.HEALTH_CONFIG_ERROR,
        expectedCode: 'UNKNOWN',
      },
      {
        name: 'ServiceDiscoveryConfigError',
        expectedReason: SAFE_ERROR_REASONS.SERVICE_DISCOVERY_CONFIG_ERROR,
        expectedCode: 'UNKNOWN',
      },
    ];

    // Guarantee every SAFE_ERROR_REASONS enum value is tested
    expect(new Set(ownCases.map((c) => c.expectedReason))).toEqual(
      new Set(Object.values(SAFE_ERROR_REASONS)),
    );

    for (const c of ownCases) {
      const err = Object.assign(new Error('secret=ev4-own-message-leak'), {
        name: c.name,
        ...(c.code ? { code: c.code } : {}),
      });
      const summary = toSafeErrorSummary(err);
      expect(Object.hasOwn(summary, 'message')).toBe(false);
      expect(summary.name).toBe(c.name);
      expect(summary.code).toBe(c.expectedCode);
      expect(summary.reason).toBe(c.expectedReason);
      expect(JSON.stringify(summary)).not.toContain('ev4-own-message-leak');
    }
  });

  it('computes fingerprint strictly from (name, code, category, reason) and NEVER from message', () => {
    const a = toSafeErrorSummary(
      Object.assign(new Error('secret-pin-1111'), { code: 'ECONNRESET' }),
    );
    const b = toSafeErrorSummary(
      Object.assign(new Error('completely-different-secret-9999'), { code: 'ECONNRESET' }),
    );
    const c = toSafeErrorSummary(
      Object.assign(new Error('secret-pin-1111'), { code: 'ECONNREFUSED' }),
    );
    const ownA = toSafeErrorSummary(
      Object.assign(new Error('own-msg-1'), { name: 'EventOutsideTransactionError' }),
    );
    const ownB = toSafeErrorSummary(
      Object.assign(new Error('own-msg-2'), { name: 'EventOutsideTransactionError' }),
    );
    const ownC = toSafeErrorSummary(
      Object.assign(new Error('own-msg-1'), { name: 'EventValidationError' }),
    );

    expect(a.fingerprint).toBe(b.fingerprint);
    expect(a.fingerprint).not.toBe(c.fingerprint);
    expect(ownA.fingerprint).toBe(ownB.fingerprint);
    expect(ownA.fingerprint).not.toBe(ownC.fingerprint);
  });

  it('unwraps circular transport wrapper objects safely without leaking extra fields', () => {
    const inner = Object.assign(new Error('amqp://u:wrapper-secret@host'), {
      code: 'ENOTFOUND',
      hostname: 'internal-host',
    });
    const wrapper: Record<string, unknown> = {
      err: inner,
      url: 'amqp://u:url-secret@host',
      password: 'field-secret',
    };
    wrapper.cause = wrapper;

    const summary = toSafeErrorSummary(wrapper);
    expect(summary.name).toBe('Error');
    expect(summary.code).toBe('ENOTFOUND');
    expect(summary.category).toBe('broker_unavailable');
    const serialized = JSON.stringify(summary);
    expect(serialized).not.toContain('wrapper-secret');
    expect(serialized).not.toContain('url-secret');
    expect(serialized).not.toContain('field-secret');
    expect(serialized).not.toContain('internal-host');
  });
});

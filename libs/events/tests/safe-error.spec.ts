import 'reflect-metadata';
import { SAFE_ERROR_REASONS } from '@lib-infrastructure/core';
import {
  DatabaseConflictError,
  DatabaseError,
  DatabaseValidationError,
} from '@lib-infrastructure/database';
import {
  EventOutsideTransactionError,
  EventValidationError,
  OutboxSafeLogger,
  formatOutboxError,
} from '../src';

describe('Allowlist OutboxLastError & OutboxSafeLogger (Zero Free Text)', () => {
  const foreignLeakVectors: Array<{ label: string; raw: string; secret: string }> = [
    // EV4 Round 4 — 6 previously leaking vectors
    {
      label: 'JSON with newline after colon',
      raw: '{"password":\n"ev4-nl-secret","ok":true}',
      secret: 'ev4-nl-secret',
    },
    {
      label: 'URL-encoded key %70assword=',
      raw: 'https://svc.local/cb?%70assword=ev4-urlenc-secret&ok=1',
      secret: 'ev4-urlenc-secret',
    },
    {
      label: 'multi-pair Cookie header',
      raw: 'Cookie: sid=ev4-cookie-1; rm=ev4-cookie-2',
      secret: 'ev4-cookie-2',
    },
    {
      label: 'Digest params after comma',
      raw: 'Authorization: Digest username="u", realm="pm", response="ev4-digest-resp"',
      secret: 'ev4-digest-resp',
    },
    {
      label: 'session object second value',
      raw: '{"session": {"a": "ev4-sess-a", "b": "ev4-sess-b"}}',
      secret: 'ev4-sess-b',
    },
    {
      label: 'folded/continued Basic header',
      raw: 'Authorization: Basic\r\n ZXZ0ZXN0OmZha2U=',
      secret: 'ZXZ0ZXN0OmZha2U=',
    },
    // Earlier EV4 round 1-3 fixtures
    {
      label: 'Authorization: Basic short b64',
      raw: 'Authorization: Basic ZXZ0ZXN0OmZha2U=',
      secret: 'ZXZ0ZXN0OmZha2U=',
    },
    {
      label: 'bearer=ev4-token',
      raw: 'failed bearer=ev4-token retry',
      secret: 'ev4-token',
    },
    {
      label: 'escaped-quote JSON password',
      raw: '{"password":"pre\\"ev4-escaped-tail"}',
      secret: 'ev4-escaped-tail',
    },
    {
      label: 'MongoDB credential URI',
      raw: 'mongodb://admin:MongoSuperSecret@mongo:27017/pm',
      secret: 'MongoSuperSecret',
    },
    {
      label: 'AMQPS credential URI',
      raw: 'amqps://rmq:RmqSuperSecret@broker:5671/vhost',
      secret: 'RmqSuperSecret',
    },
    {
      label: 'Email + JWT + hex + base64',
      raw: 'alice@example.com eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxIn0.sig123456 0123456789abcdef0123456789abcdef c2VjcmV0X2Jhc2U2NF92YWx1ZQ==',
      secret: 'alice@example.com',
    },
  ];

  it.each(foreignLeakVectors)(
    'never persists or logs foreign error message for $label',
    ({ raw, secret }) => {
      const foreign = Object.assign(new Error(raw), {
        name: 'IllegalOperationError',
        code: 'ECONNRESET',
        cause: new Error(`cause-${secret}`),
      });
      const at = new Date('2026-12-05T11:00:00.000Z');
      const persisted = formatOutboxError(foreign, { attempt: 2, at });

      expect(Object.hasOwn(persisted, 'message')).toBe(false);
      expect(persisted).toEqual({
        name: 'IllegalOperationError',
        code: 'ECONNRESET',
        category: 'broker_unavailable',
        attempt: 2,
        at: '2026-12-05T11:00:00.000Z',
        fingerprint: expect.stringMatching(/^[0-9a-f]{16}$/),
      });
      expect(JSON.stringify(persisted)).not.toContain(secret);

      const logger = new OutboxSafeLogger('OutboxRelayService');
      const captured: string[] = [];
      const warnSpy = jest
        .spyOn(Object.getPrototypeOf(OutboxSafeLogger.prototype), 'warn')
        .mockImplementation((msg: unknown) => {
          captured.push(String(msg));
        });
      try {
        logger.warn('Outbox publish failed', {
          eventId: '550e8400-e29b-41d4-a716-446655440000',
          source: 'w-resource-management',
          routingKey: 'task.completed',
          ...persisted,
        });
        expect(captured).toHaveLength(1);
        expect(captured[0]).not.toContain(secret);
        expect(captured[0]).toContain('550e8400-e29b-41d4-a716-446655440000');
        expect(captured[0]).toContain('w-resource-management');
        expect(captured[0]).toContain('task.completed');
      } finally {
        warnSpy.mockRestore();
      }
    },
  );

  it('rejects hostile AND identifier-shaped secret error.name and error.code (ev4_private_note, s7pass)', () => {
    const cases = [
      Object.assign(new Error('secret-body'), {
        name: 'Error password=leaked_name_secret',
        code: 'https://u:leaked_code_secret@host',
      }),
      Object.assign(new Error('secret-body'), {
        name: 'ev4_private_note',
        code: 's7pass',
      }),
      Object.assign(new Error('secret-body'), {
        name: 's7pass',
        code: 'ev4_private_note',
      }),
    ];

    for (const hostile of cases) {
      const persisted = formatOutboxError(hostile, { attempt: 1 });
      expect(persisted.name).toBe('Error');
      expect(persisted.code).toBe('UNKNOWN');
      expect(Object.hasOwn(persisted, 'message')).toBe(false);
      const json = JSON.stringify(persisted);
      expect(json).not.toContain('leaked_name_secret');
      expect(json).not.toContain('leaked_code_secret');
      expect(json).not.toContain('ev4_private_note');
      expect(json).not.toContain('s7pass');
      expect(json).not.toContain('secret-body');
    }
  });

  const categoryCases: Array<{
    label: string;
    makeError: () => unknown;
    expectedCategory: string;
    expectedCode: string | number;
  }> = [
    {
      label: 'ECONNREFUSED network error',
      makeError: () => Object.assign(new Error('connect ECONNREFUSED'), { code: 'ECONNREFUSED' }),
      expectedCategory: 'broker_unavailable',
      expectedCode: 'ECONNREFUSED',
    },
    {
      label: 'ENOTFOUND DNS error',
      makeError: () => Object.assign(new Error('getaddrinfo ENOTFOUND'), { code: 'ENOTFOUND' }),
      expectedCategory: 'broker_unavailable',
      expectedCode: 'ENOTFOUND',
    },
    {
      label: 'MongoServerSelectionError',
      makeError: () =>
        Object.assign(new Error('Server selection failed'), {
          name: 'MongoServerSelectionError',
        }),
      expectedCategory: 'broker_unavailable',
      expectedCode: 'UNKNOWN',
    },
    {
      label: 'AMQP 541 internal error',
      makeError: () => Object.assign(new Error('INTERNAL_ERROR'), { code: 541 }),
      expectedCategory: 'broker_unavailable',
      expectedCode: 541,
    },
    {
      label: 'ETIMEDOUT error',
      makeError: () => Object.assign(new Error('socket timeout'), { code: 'ETIMEDOUT' }),
      expectedCategory: 'timeout',
      expectedCode: 'ETIMEDOUT',
    },
    {
      label: 'TimeoutError by name',
      makeError: () => Object.assign(new Error('deadline exceeded'), { name: 'TimeoutError' }),
      expectedCategory: 'timeout',
      expectedCode: 'UNKNOWN',
    },
    {
      label: 'RabbitMQ publish timed out message',
      makeError: () => new Error('RabbitMQ publish timed out'),
      expectedCategory: 'timeout',
      expectedCode: 'UNKNOWN',
    },
    {
      label: 'AMQP channel closed replyCode 404',
      makeError: () => Object.assign(new Error('NOT_FOUND'), { replyCode: 404 }),
      expectedCategory: 'channel_closed',
      expectedCode: 404,
    },
    {
      label: 'AMQP connection forced close replyCode 320',
      makeError: () => Object.assign(new Error('CONNECTION_FORCED'), { replyCode: 320 }),
      expectedCategory: 'channel_closed',
      expectedCode: 320,
    },
    {
      label: 'RabbitMQ shutting down',
      makeError: () => new Error('RabbitMQ is shutting down'),
      expectedCategory: 'channel_closed',
      expectedCode: 'UNKNOWN',
    },
    {
      label: 'publish nacked',
      makeError: () => Object.assign(new Error('Message nacked'), { code: 'PUBLISH_NACKED' }),
      expectedCategory: 'publish_nacked',
      expectedCode: 'PUBLISH_NACKED',
    },
    {
      label: 'unroutable / no matching queue',
      makeError: () => new Error('RabbitMQ message has no matching queue'),
      expectedCategory: 'publish_nacked',
      expectedCode: 'UNKNOWN',
    },
    {
      label: 'SyntaxError serialization failure',
      makeError: () => new SyntaxError('Unexpected token'),
      expectedCategory: 'serialization',
      expectedCode: 'UNKNOWN',
    },
    {
      label: 'EventValidationError',
      makeError: () => new EventValidationError('TaskCompletedEvent', ['taskId']),
      expectedCategory: 'serialization',
      expectedCode: 'UNKNOWN',
    },
    {
      label: 'unknown arbitrary error',
      makeError: () => new Error('something unexpected happened'),
      expectedCategory: 'unknown',
      expectedCode: 'UNKNOWN',
    },
  ];

  it.each(categoryCases)(
    'maps $label to category=$expectedCategory and code=$expectedCode',
    ({ makeError, expectedCategory, expectedCode }) => {
      const out = formatOutboxError(makeError(), { attempt: 1 });
      expect(out.category).toBe(expectedCategory);
      expect(out.code).toBe(expectedCode);
      expect(out.fingerprint).toMatch(/^[0-9a-f]{16}$/);
      expect(Object.hasOwn(out, 'message')).toBe(false);
    },
  );

  it('computes fingerprint strictly from (name, code, category, reason) — identical across different messages', () => {
    const a = formatOutboxError(
      Object.assign(new Error('secret-alpha-1'), { code: 'ECONNRESET' }),
    );
    const b = formatOutboxError(
      Object.assign(new Error('secret-beta-2'), { code: 'ECONNRESET' }),
    );
    const c = formatOutboxError(
      Object.assign(new Error('secret-alpha-1'), { code: 'ECONNREFUSED' }),
    );
    expect(a.fingerprint).toBe(b.fingerprint);
    expect(a.fingerprint).not.toBe(c.fingerprint);
  });

  const allOwnReasonCases: Array<{
    name: string;
    expectedReason: string;
    makeError: () => Error;
    secret: string;
  }> = [
    {
      name: 'EventOutsideTransactionError',
      expectedReason: SAFE_ERROR_REASONS.EVENT_OUTSIDE_TRANSACTION,
      makeError: () => new EventOutsideTransactionError('ev4_secret_event_name'),
      secret: 'ev4_secret_event_name',
    },
    {
      name: 'EventValidationError',
      expectedReason: SAFE_ERROR_REASONS.EVENT_VALIDATION_FAILED,
      makeError: () =>
        new EventValidationError(
          'TaskCompletedEvent',
          ['taskId'],
          'password=ev4_own_validation_secret',
        ),
      secret: 'ev4_own_validation_secret',
    },
    {
      name: 'EventNotRegisteredError',
      expectedReason: SAFE_ERROR_REASONS.EVENT_NOT_REGISTERED,
      makeError: () =>
        Object.assign(new Error('secret=ev4_not_reg_secret'), {
          name: 'EventNotRegisteredError',
        }),
      secret: 'ev4_not_reg_secret',
    },
    {
      name: 'OutboxLeaseLostError',
      expectedReason: SAFE_ERROR_REASONS.OUTBOX_LEASE_LOST,
      makeError: () =>
        Object.assign(new Error('secret=ev4_lease_lost_secret'), {
          name: 'OutboxLeaseLostError',
        }),
      secret: 'ev4_lease_lost_secret',
    },
    {
      name: 'DatabaseError',
      expectedReason: SAFE_ERROR_REASONS.DATABASE_UNAVAILABLE,
      makeError: () => new DatabaseError('mongodb://u:ev4_own_db_secret@h'),
      secret: 'ev4_own_db_secret',
    },
    {
      name: 'DatabaseValidationError',
      expectedReason: SAFE_ERROR_REASONS.DATABASE_VALIDATION_FAILED,
      makeError: () =>
        Object.assign(new DatabaseValidationError(), {
          message: 'secret=ev4_db_val_secret',
        }),
      secret: 'ev4_db_val_secret',
    },
    {
      name: 'DatabaseConflictError',
      expectedReason: SAFE_ERROR_REASONS.DATABASE_CONFLICT,
      makeError: () =>
        Object.assign(new DatabaseConflictError(), {
          message: 'secret=ev4_db_conflict_secret',
        }),
      secret: 'ev4_db_conflict_secret',
    },
    {
      name: 'GatewayInputError',
      expectedReason: SAFE_ERROR_REASONS.GATEWAY_INPUT_INVALID,
      makeError: () =>
        Object.assign(new Error('secret=ev4_gw_secret'), {
          name: 'GatewayInputError',
        }),
      secret: 'ev4_gw_secret',
    },
    {
      name: 'KeycloakError',
      expectedReason: SAFE_ERROR_REASONS.KEYCLOAK_ERROR,
      makeError: () =>
        Object.assign(new Error('secret=ev4_kc_secret'), {
          name: 'KeycloakError',
        }),
      secret: 'ev4_kc_secret',
    },
    {
      name: 'PaginationError',
      expectedReason: SAFE_ERROR_REASONS.PAGINATION_ERROR,
      makeError: () =>
        Object.assign(new Error('secret=ev4_pag_secret'), {
          name: 'PaginationError',
        }),
      secret: 'ev4_pag_secret',
    },
    {
      name: 'HealthConfigError',
      expectedReason: SAFE_ERROR_REASONS.HEALTH_CONFIG_ERROR,
      makeError: () =>
        Object.assign(new Error('secret=ev4_health_secret'), {
          name: 'HealthConfigError',
        }),
      secret: 'ev4_health_secret',
    },
    {
      name: 'ServiceDiscoveryConfigError',
      expectedReason: SAFE_ERROR_REASONS.SERVICE_DISCOVERY_CONFIG_ERROR,
      makeError: () =>
        Object.assign(new Error('secret=ev4_sd_secret'), {
          name: 'ServiceDiscoveryConfigError',
        }),
      secret: 'ev4_sd_secret',
    },
  ];

  it('covers every SAFE_ERROR_REASONS enum value in the own-error table', () => {
    expect(new Set(allOwnReasonCases.map((c) => c.expectedReason))).toEqual(
      new Set(Object.values(SAFE_ERROR_REASONS)),
    );
  });

  it.each(allOwnReasonCases)(
    'maps own-library error $name to reason=$expectedReason and NEVER persists or logs free-text message',
    ({ name, expectedReason, makeError, secret }) => {
      const out = formatOutboxError(makeError(), { attempt: 1 });
      expect(out.name).toBe(name);
      expect(out.reason).toBe(expectedReason);
      expect(Object.hasOwn(out, 'message')).toBe(false);
      expect(JSON.stringify(out)).not.toContain(secret);
    },
  );

  it('OutboxSafeLogger preserves unmasked eventId/source/routingKey and never emits free-text message', () => {
    const logger = new OutboxSafeLogger('OutboxRelayService');
    const captured: string[] = [];
    const warnSpy = jest
      .spyOn(Object.getPrototypeOf(OutboxSafeLogger.prototype), 'warn')
      .mockImplementation((msg: unknown) => {
        captured.push(String(msg));
      });
    try {
      logger.warn('Outbox publish failed', {
        eventId: '550e8400-e29b-41d4-a716-446655440000',
        source: 'w-resource-management-prod-01',
        routingKey: 'time_entry.submitted_for_review',
        name: 'DatabaseError',
        code: 'DEPENDENCY_UNAVAILABLE',
        category: 'broker_unavailable',
        reason: SAFE_ERROR_REASONS.DATABASE_UNAVAILABLE,
        // Even if a caller accidentally includes a free-text message, logger drops it
        message: 'should-never-be-logged-secret',
      } as unknown);
      expect(captured).toHaveLength(1);
      const parsed = JSON.parse(captured[0]);
      expect(parsed.eventId).toBe('550e8400-e29b-41d4-a716-446655440000');
      expect(parsed.source).toBe('w-resource-management-prod-01');
      expect(parsed.routingKey).toBe('time_entry.submitted_for_review');
      expect(parsed.reason).toBe(SAFE_ERROR_REASONS.DATABASE_UNAVAILABLE);
      expect(Object.hasOwn(parsed, 'message')).toBe(false);
      expect(captured[0]).not.toContain('should-never-be-logged-secret');
    } finally {
      warnSpy.mockRestore();
    }
  });
});

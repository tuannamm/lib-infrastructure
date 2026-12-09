# @lib-infrastructure/keycloak

NestJS module kết nối Keycloak Admin API bằng service account, dùng native `fetch` trên Node 24. Mỗi worker có credential và cache token riêng; thư viện không thay đổi realm hay cấp quyền.

## Import trực tiếp

Liên kết dependency từ workspace root:

```bash
npm install @lib-infrastructure/keycloak --workspace <worker-package>
```

Nạp ENV (xem [.env.example](.env.example)) trước khi Nest khởi tạo provider, sau đó import module và inject client:

```ts
import { Injectable, Module } from '@nestjs/common';
import {
  KeycloakModule,
  KeycloakHttpClient,
} from '@lib-infrastructure/keycloak';

@Injectable()
export class WorkerService {
  constructor(private readonly keycloak: KeycloakHttpClient) {}

  getUsers() {
    return this.keycloak.json<Array<{ id: string; username: string }>>(
      '/users',
    );
  }
}

@Module({ imports: [KeycloakModule], providers: [WorkerService] })
export class WorkerModule {}
```

Module không global. Import trong module chứa provider cần client. Cấu hình thiếu/không hợp lệ khiến bootstrap thất bại; import và bootstrap không gọi mạng. Request đầu tiên mới lấy token.

## Cấu hình

| Option         | ENV                      | Mặc định                                                                                         |
| -------------- | ------------------------ | ------------------------------------------------------------------------------------------------ |
| `keycloakUrl`  | `KEYCLOAK_URL`           | Bắt buộc; HTTP(S), cho phép context path như `/auth`, không chứa credential, query hoặc fragment |
| `realm`        | `KEYCLOAK_REALM`         | Bắt buộc                                                                                         |
| `clientId`     | `KEYCLOAK_CLIENT_ID`     | Bắt buộc                                                                                         |
| `clientSecret` | `KEYCLOAK_CLIENT_SECRET` | Bắt buộc                                                                                         |
| `timeoutMs`    | `KEYCLOAK_TIMEOUT_MS`    | 3000; số nguyên từ 1 đến 60000                                                                   |

`KeycloakOptions` cho phép bỏ qua từng field để dùng ENV. Giá trị tường minh luôn ghi đè ENV, kể cả khi ENV chứa giá trị không hợp lệ. Module không tự đọc file `.env`.

```ts
KeycloakModule.forRoot({ realm: 'pm', timeoutMs: 5000 });
```

Async factory có thể import module và inject dependency; factory trả `KeycloakOptions` hoặc `Promise<KeycloakOptions>`:

```ts
import { ConfigModule, ConfigService } from '@nestjs/config';

@Module({
  imports: [
    KeycloakModule.forRootAsync({
      imports: [ConfigModule],
      inject: [ConfigService],
      useFactory: (config: ConfigService) => ({
        keycloakUrl: config.getOrThrow<string>('KEYCLOAK_URL'),
        realm: config.getOrThrow<string>('KEYCLOAK_REALM'),
        clientId: config.getOrThrow<string>('KEYCLOAK_CLIENT_ID'),
        clientSecret: config.getOrThrow<string>('KEYCLOAK_CLIENT_SECRET'),
        timeoutMs: 5000,
      }),
    }),
  ],
})
export class WorkerModule {}
```

`forRoot` và `forRootAsync` dùng module đăng ký nội bộ riêng, không khởi tạo thêm cấu hình ENV mặc định. V1 dùng một kết nối realm/service account trong mỗi worker; chọn một cách đăng ký cho worker đó.

## Client và lỗi

- `request(path, method = 'GET', body?)`: trả `Response` thành công; caller chịu trách nhiệm đọc hoặc hủy body.
- `json<T>(path)`: GET và parse JSON.
- `command(path, method, body?)`: gửi request, hủy body khi thành công.

`path` là đường dẫn tương đối với `/admin/realms/{realm}`, ví dụ `/users`, `/roles`. Body được mã hóa JSON. Token dùng grant `client_credentials`, cache tới trước thời điểm hết hạn 15 giây; các request đồng thời dùng chung một lần lấy token. Cache không chia sẻ giữa client instance hoặc process.

Admin API trả 401 sẽ vô hiệu token tương ứng và thử lại tối đa một lần. Không retry lỗi mạng, timeout, 5xx hoặc lỗi lấy token. Request sau vẫn có thể thử lấy token lại nếu lần trước thất bại.

`KeycloakError` có `kind`, `status` (nếu có) và `operationUncertain`. Các kind: `configuration`, `authentication`, `http`, `network`, `timeout`, `invalid_response`, `invalid_request`. Lỗi token có kind `authentication`; status được giữ khi token endpoint trả HTTP lỗi. Thông báo không chứa token, secret, response body hay lỗi gốc.

Khi request ghi gặp lỗi mạng/timeout, `operationUncertain = true`: Keycloak có thể đã xử lý, cần đối soát trước khi gửi lại. Lỗi khi lấy token luôn có `operationUncertain = false` vì request Admin chưa gửi. Worker tự ánh xạ lỗi kỹ thuật sang lỗi nghiệp vụ; thư viện không chứa logic user/role.

## Quyền service account cho w-identity

Client cần bật client authentication và service accounts. Cấp các client role của `realm-management` theo các thao tác hiện tại:

| Quyền          | Thao tác                                                                       |
| -------------- | ------------------------------------------------------------------------------ |
| `view-users`   | Tìm/đọc user và role mapping                                                   |
| `manage-users` | Tạo/cập nhật/khóa user, gán/gỡ role, logout session, gửi execute-actions-email |
| `view-realm`   | Đọc danh sách realm role và role theo tên                                      |

Đây là bộ quyền của fixture `w-identity` hiện có; không cần `realm-admin`. Role cần gán phải có sẵn trong realm. Email action cần SMTP được cấu hình tại Keycloak. Mỗi worker dùng credential riêng theo thao tác cần thực hiện. Thư viện không tự tạo client, role hay quyền.

## Kiểm tra từ workspace root

```bash
npm exec nx -- run-many -t build typecheck lint test -p keycloak w-identity
npm exec nx run identity-e2e:test:e2e
```

Unit test thư viện dùng fetch giả và Nest application context thật, không cần Keycloak. E2E của `w-identity` dùng Keycloak/MongoDB/RabbitMQ cùng gateway và registry, tạo rồi dọn realm/database/queue riêng; xem [README w-identity](../../../w-identity/README.md).

## Fake JWKS for E2E (TI-D4)

The separate `@lib-infrastructure/keycloak/testing` entry point uses Node crypto and HTTP only. Each `startFakeJwks()` creates a fresh RSA-2048 key pair, random key ID, unique realm and OS-assigned local port. The production entry point does not export the helper.

```ts
import { startFakeJwks } from '@lib-infrastructure/keycloak/testing';

const auth = await startFakeJwks({ audience: 'w-identity' });
try {
  // Pass these values to the gateway process before startup.
  const env = {
    KEYCLOAK_ISSUER: auth.issuer,
    KEYCLOAK_AUDIENCE: 'w-identity',
  };
  const token = auth.signToken({
    sub: 'test-user-id',
    realm_access: { roles: ['member'] },
  });
  // Send Authorization: Bearer <token> through the gateway.
} finally {
  await auth.close();
}
```

API: `startFakeJwks({ host?, realm?, audience?, clientId? })` returns `{ issuer, jwksUrl, audience, kid, signToken(claims), close() }`. `signToken` is synchronous and requires `sub`. Defaults include `iss`, `aud`, `azp`, `iat`, `exp` (five minutes), `jti`, and payload `typ: 'Bearer'`; header uses `alg: 'RS256'`, `typ: 'JWT'` and `kid`. Claims override defaults, including `iss`, `aud`, `exp`, and `typ` for negative tests. Realm roles are optional; the gateway intentionally ignores roles and resolves permissions through w-authorization. `close()` is asynchronous and idempotent. No process environment is changed.

The public key is served at both `${issuer}/protocol/openid-connect/certs` and `/jwks.json`. Other paths return 404; unsupported methods return 405. There is no OIDC discovery, token/login endpoint, refresh/session handling, or Admin API.

### Service configuration

No service configuration changes are needed:

| Consumer | Environment / configuration |
| --- | --- |
| api-gateway | `KEYCLOAK_ISSUER=auth.issuer`, `KEYCLOAK_AUDIENCE=w-identity`; the gateway derives the certs URL from the issuer. Tests constructing `GatewayConfig` directly use `auth: { issuer: auth.issuer, audience: 'w-identity' }`. There is no separate JWKS URL environment variable. |
| w-identity | `KEYCLOAK_ISSUER=auth.issuer` for its actor policy. JWT verification happens at the gateway; w-identity does not fetch JWKS. Its `KEYCLOAK_URL`, `KEYCLOAK_REALM`, `KEYCLOAK_CLIENT_ID`, and `KEYCLOAK_CLIENT_SECRET` still configure the independent Admin API dependency. |
| Centrifugo | `CENTRIFUGO_CLIENT_TOKEN_JWKS_PUBLIC_ENDPOINT=<reachable auth.jwksUrl>`, `CENTRIFUGO_CLIENT_TOKEN_ISSUER=auth.issuer`, `CENTRIFUGO_CLIENT_TOKEN_AUDIENCE=w-identity`. Existing test stacks already set these environment variables. |

For Docker Centrifugo, start with `{ host: '0.0.0.0' }`, copy `auth.jwksUrl` into a `URL`, and replace only its hostname with `host.docker.internal`. Keep the issuer claim and issuer setting equal to `auth.issuer`; the endpoint hostname may differ. Existing Docker tests also set `CENTRIFUGO_CLIENT_TOKEN_INSECURE_SKIP_JWKS_ENDPOINT_SAFETY_CHECK=true` to allow a private test endpoint. On Linux, provide the Docker host-gateway mapping for `host.docker.internal`. Close Centrifugo before closing the helper.

### Suite migration boundary (TI3)

Keep **`tests/identity-e2e/test/identity.e2e.spec.ts` on real Keycloak**. It exercises real token issuance, JWT verification, user CRUD, role mappings, disable/session behavior, and email actions. This is the retained end-to-end authentication and Admin API contract suite.

| Suite | Recommendation |
| --- | --- |
| `tests/notification-e2e/test/notification.e2e.spec.ts` | Switch token issuance and gateway/Centrifugo verification to this helper. Its stack also seeds users and assigns roles through real w-identity; replace or retain that Admin API fixture dependency explicitly. Signing tokens alone cannot remove its Keycloak container. |
| `tests/resource-e2e/test/{resource,event-publishing,approval-migration}.e2e.spec.ts` | Switch access tokens to this helper. Their shared stack also uses real w-identity profile/directory and role setup; provide an Admin API/directory fixture before removing Keycloak. |
| `tests/approval-e2e/test/approval.e2e.spec.ts` | Replace duplicated RSA/JWKS/token code; retain its existing token/Admin API stub for directory lookups. |
| `tests/activity-log-e2e/test/activity-log.e2e.spec.ts` | Replace duplicated RSA/JWKS/token code; retain its existing token/Admin API stub for directory lookups. |
| `apps/w-notification/test/notification.integration.spec.ts` | Replace its existing local signer/JWKS server; it already uses fake JWKS with Centrifugo. |
| `apps/api-gateway/test/gateway.e2e.spec.ts` | Uses this helper for authenticated routes; the separate gateway JWKS proof also lives under api-gateway/test. |
| `apps/service-discovery/test/registry.e2e.spec.ts` and infrastructure event E2E tests | No Keycloak dependency; no migration needed. |

Existing suites are unchanged in TI2. The isolated proof in `apps/api-gateway/test/gateway-jwks.e2e.spec.ts` uses real HTTP, the production gateway authenticator and handler, a real JWKS HTTP fetch, and a TCP echo backend. It does not start Keycloak, MongoDB, RabbitMQ, Redis or Centrifugo.

```bash
npm exec nx -- run api-gateway:test:e2e
npm exec nx -- run keycloak:test
```

The proof checks HTTP 200 and forwarded actor for a valid fake token, then HTTP 401 for another signing key, wrong issuer, expired token, wrong audience, and an ID token.

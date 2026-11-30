# Gateway RPC

Contract chung cho message TCP NestJS: `{ pattern, data }`, trong đó `pattern` là OpenAPI operationId. `data` là object phẳng chứa path, query, body và metadata do gateway đặt; không có `meta.project` hoặc `meta.operationId`.

## Gateway

```ts
import {
  buildGatewayData,
  findSpecNameIssues,
} from '@lib-infrastructure/gateway-rpc';

const issues = findSpecNameIssues({
  path: ['id'],
  query: ['page'],
  body: ['name'],
});
if (issues.length)
  throw new Error(
    `Tên trường không hợp lệ: ${issues.map((issue) => `${issue.field}: ${issue.reason}`).join(', ')}`,
  );
const data = buildGatewayData({
  params: { id: '123' },
  query: { page: '1' },
  body: { name: 'Ví dụ' },
  user: { sub: 'user-id', iss: 'issuer', permissions: ['read'] },
  requestId: 'request-id',
  idempotencyKey: 'key',
});
client.send('updateExample', data);
```

Chỉ gửi `permissions` khi route cho phép chuyển tiếp quyền. Khóa trùng, khóa dành riêng và khóa nguy hiểm bị từ chối trước khi gửi.

## Worker

```ts
import { Controller, Module, UseFilters } from '@nestjs/common';
import { MessagePattern } from '@nestjs/microservices';
import { IsString } from 'class-validator';
import {
  GatewayInput,
  GatewayRpcModule,
  CurrentActor,
  RequestId,
  NoInput,
  OptionalField,
  createGatewayErrorFilter,
} from '@lib-infrastructure/gateway-rpc/worker';
import type { GatewayActor } from '@lib-infrastructure/gateway-rpc';

class UpdateInput {
  @IsString() id!: string;
  @OptionalField() @IsString() name?: string;
}
const ErrorFilter = createGatewayErrorFilter({
  service: 'example',
  map: () => undefined,
});
@Controller()
@UseFilters(new ErrorFilter())
class ExampleController {
  @MessagePattern('updateExample')
  update(
    @GatewayInput(UpdateInput) input: UpdateInput,
    @CurrentActor() actor: GatewayActor,
    @RequestId() requestId: string | undefined,
  ) {
    return { input, userId: actor.userId, requestId };
  }

  @MessagePattern('health')
  @NoInput()
  health() {
    return 'ok';
  }
}
@Module({
  imports: [GatewayRpcModule.forRoot()],
  controllers: [ExampleController],
})
class AppModule {}
```

Mọi trường DTO phải có decorator validate. `OptionalField()` chỉ bỏ qua trường vắng mặt; `undefined` được coi như vắng mặt; `null` luôn bị từ chối. `PageQuery`, `ToInt`, `ToArray`, `IsNonBlank`, `IsIsoDate`, `IsUuidV4` và `RequireAtLeastOne` hỗ trợ các trường phổ biến. Module kiểm tra mọi `@MessagePattern` khi khởi động; `@EventPattern` không thuộc contract này. Filter chuyển lỗi sang `{ statusCode, code, message, details? }` và không để lộ lỗi nội bộ.

Entry root chỉ cung cấp contract và API gateway, không tải NestJS hoặc class-validator/class-transformer. Worker import các API xử lý RPC từ subpath `/worker`; các peer dependency tùy chọn này cần được cài tại service worker.

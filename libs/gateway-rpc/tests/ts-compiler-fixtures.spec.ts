require('reflect-metadata');
import { test, jest } from '@jest/globals';
jest.setTimeout(60000);
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const ts = require('typescript');
const { NestFactory } = require('@nestjs/core');
const { ClientProxyFactory, Transport } = require('@nestjs/microservices');
const { firstValueFrom } = require('rxjs');

const FIXTURE_PACKAGES = [
  '@nestjs/common',
  '@nestjs/core',
  '@nestjs/microservices',
  'class-validator',
  'class-transformer',
  'reflect-metadata',
  'rxjs',
  'typescript',
  '@types/node',
  '@lib-infrastructure/pagination',
  '@lib-infrastructure/gateway-rpc',
];

function resolvePackageRoot(pkg) {
  let resolved;
  try {
    resolved = require.resolve(`${pkg}/package.json`);
  } catch {
    resolved = require.resolve(pkg);
  }
  let current = path.dirname(resolved);
  while (true) {
    const candidate = path.join(current, 'package.json');
    if (fs.existsSync(candidate)) {
      try {
        const meta = JSON.parse(fs.readFileSync(candidate, 'utf8'));
        if (meta.name === pkg) return current;
      } catch {
        /* continue walking up */
      }
    }
    const parent = path.dirname(current);
    if (parent === current) return path.dirname(resolved);
    current = parent;
  }
}

function findEnclosingNodeModules(resolvedPath) {
  let current = path.dirname(resolvedPath);
  while (true) {
    if (path.basename(current) === 'node_modules') return current;
    const parent = path.dirname(current);
    if (parent === current) return null;
    current = parent;
  }
}

/**
 * Links fixture dependencies using Node's resolver from this test module's own
 * location so compilation and runtime loading work in both a hoisted monorepo
 * and a standalone lib-infrastructure checkout (as well as split layouts).
 */
function linkFixtureDependencies(dir) {
  const resolvedRoots = new Map();
  const nodeModulesDirs = new Set();

  for (const pkg of FIXTURE_PACKAGES) {
    const pkgRoot = resolvePackageRoot(pkg);
    resolvedRoots.set(pkg, pkgRoot);
    const nmDir = findEnclosingNodeModules(path.join(pkgRoot, 'package.json'));
    if (nmDir) nodeModulesDirs.add(nmDir);
  }

  const targetNodeModules = path.join(dir, 'node_modules');
  if (nodeModulesDirs.size === 1) {
    const [singleRoot] = nodeModulesDirs;
    const allPresentInSingleRoot = FIXTURE_PACKAGES.every((pkg) =>
      fs.existsSync(path.join(singleRoot, pkg, 'package.json')),
    );
    if (allPresentInSingleRoot) {
      fs.symlinkSync(singleRoot, targetNodeModules, 'dir');
      return;
    }
  }

  fs.mkdirSync(targetNodeModules, { recursive: true });
  for (const [pkg, pkgRoot] of resolvedRoots) {
    const dest = path.join(targetNodeModules, pkg);
    fs.mkdirSync(path.dirname(dest), { recursive: true });
    fs.symlinkSync(pkgRoot, dest, 'dir');
  }
}

/**
 * Compiles real TypeScript fixtures using the exact compiler options configured
 * by the worker services (w-identity, w-authorization, w-resource-management):
 * module=nodenext, moduleResolution=nodenext, isolatedModules=true,
 * emitDecoratorMetadata=true, experimentalDecorators=true, target=ES2023,
 * strict=true, strictPropertyInitialization=false.
 */
function compileFixtures(files) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gateway-rpc-ts-fixtures-'));
  const outDir = path.join(dir, 'dist');
  // Services run CommonJS under nodenext (no "type": "module" in package.json)
  fs.writeFileSync(
    path.join(dir, 'package.json'),
    JSON.stringify({ name: 'ts-fixture', private: true }),
  );
  linkFixtureDependencies(dir);

  const sourcePaths = {};
  for (const [name, pkgName] of [
    ['pagination', '@lib-infrastructure/pagination'],
    ['gateway-rpc', '@lib-infrastructure/gateway-rpc'],
    ['core', '@lib-infrastructure/core'],
    ['health', '@org/health'],
    ['service-discovery-client', '@org/service-discovery-client'],
  ]) {
    const directory = path.join(dir, 'vendor', name);
    fs.cpSync(path.resolve(__dirname, '../../', name, 'src'), directory, {
      recursive: true,
      filter: (src) => !src.endsWith('.spec.ts'),
    });
    sourcePaths[pkgName] = [path.join(directory, 'index.ts')];
    sourcePaths[`${pkgName}/*`] = [path.join(directory, '*.ts')];
  }
  const rootNames = [];
  for (const [name, content] of Object.entries(files)) {
    const filePath = path.join(dir, name);
    fs.mkdirSync(path.dirname(filePath), { recursive: true });
    fs.writeFileSync(filePath, content);
    rootNames.push(filePath);
  }

  const options = {
    types: ['node'],
    typeRoots: [path.join(dir, 'node_modules/@types')],
    paths: sourcePaths,
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    resolvePackageJsonExports: true,
    esModuleInterop: true,
    isolatedModules: true,
    declaration: true,
    emitDecoratorMetadata: true,
    experimentalDecorators: true,
    allowSyntheticDefaultImports: true,
    target: ts.ScriptTarget.ES2023,
    strict: true,
    strictPropertyInitialization: false,
    skipLibCheck: true,
    rootDir: dir,
    outDir,
  };

  const program = ts.createProgram(rootNames, options);
  const emitResult = program.emit();
  const diagnostics = ts
    .getPreEmitDiagnostics(program)
    .concat(emitResult.diagnostics);
  if (diagnostics.length > 0) {
    const formatted = diagnostics
      .map((d) => ts.flattenDiagnosticMessageText(d.messageText, '\n'))
      .join('\n');
    fs.rmSync(dir, { recursive: true, force: true });
    throw new Error(`TypeScript fixture compilation failed:\n${formatted}`);
  }
  return {
    dir,
    outDir,
    cleanup() {
      fs.rmSync(dir, { recursive: true, force: true });
    },
  };
}

test('real TypeScript compiler fixtures: erased types fail startup and value-imported DTOs succeed', async () => {
  const fixtures = compileFixtures({
    'dtos.ts': `
      import { IsString } from 'class-validator';
      import { defineListSpec } from '@lib-infrastructure/pagination';
      import {
        CursorPageQuery,
        OptionalField,
      } from '@lib-infrastructure/gateway-rpc/worker';

      export class RealDto {
        @IsString()
        name: string;

        @OptionalField()
        @IsString()
        note?: string;
      }

      export const demoSpec = defineListSpec({
        sortable: { createdAt: { field: 'createdAt', type: 'date' } },
        defaultSort: { by: 'createdAt', order: 'desc' },
        limit: { default: 10, max: 50 },
      });

      export class RealCursorQuery extends CursorPageQuery(demoSpec) {}
    `,
    'bad-import-type.ts': `
      import { Controller, Module } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
      import type { RealDto } from './dtos.js';

      @Controller()
      export class ImportTypeController {
        @MessagePattern('ts.importType')
        handle(@Payload() input: RealDto) {
          return input;
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [ImportTypeController],
      })
      export class App {}
    `,
    'bad-interface.ts': `
      import { Controller, Module } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';

      interface InlineDto {
        name: string;
      }

      @Controller()
      export class InterfaceController {
        @MessagePattern('ts.interface')
        handle(@Payload() input: InlineDto) {
          return input;
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [InterfaceController],
      })
      export class App {}
    `,
    'bad-type-alias.ts': `
      import { Controller, Module } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';

      type AliasDto = { name: string };

      @Controller()
      export class TypeAliasController {
        @MessagePattern('ts.typeAlias')
        handle(@Payload() input: AliasDto) {
          return input;
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [TypeAliasController],
      })
      export class App {}
    `,
    'bad-partial.ts': `
      import { Controller, Module } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
      import { RealDto } from './dtos.js';

      @Controller()
      export class PartialController {
        @MessagePattern('ts.partial')
        handle(@Payload() input: Partial<RealDto>) {
          return input;
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [PartialController],
      })
      export class App {}
    `,
    'bad-pick.ts': `
      import { Controller, Module } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
      import { RealDto } from './dtos.js';

      @Controller()
      export class PickController {
        @MessagePattern('ts.pick')
        handle(@Payload() input: Pick<RealDto, 'name'>) {
          return input;
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [PickController],
      })
      export class App {}
    `,
    'bad-omit.ts': `
      import { Controller, Module } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import { GatewayRpcModule } from '@lib-infrastructure/gateway-rpc/worker';
      import { RealDto } from './dtos.js';

      @Controller()
      export class OmitController {
        @MessagePattern('ts.omit')
        handle(@Payload() input: Omit<RealDto, 'note'>) {
          return input;
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [OmitController],
      })
      export class App {}
    `,
    'bad-instance-type.ts': `
      import { Controller, Module } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import {
        CursorPageQuery,
        GatewayRpcModule,
      } from '@lib-infrastructure/gateway-rpc/worker';
      import { demoSpec } from './dtos.js';

      const DynamicQuery = CursorPageQuery(demoSpec);
      type DynamicQueryInstance = InstanceType<typeof DynamicQuery>;

      @Controller()
      export class InstanceTypeController {
        @MessagePattern('ts.instanceType')
        handle(@Payload() input: DynamicQueryInstance) {
          return input;
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [InstanceTypeController],
      })
      export class App {}
    `,
    'good-value-import.ts': `
      import { Controller, Module, UseFilters } from '@nestjs/common';
      import { MessagePattern, Payload } from '@nestjs/microservices';
      import {
        createGatewayErrorFilter,
        GatewayRpcModule,
      } from '@lib-infrastructure/gateway-rpc/worker';
      import { RealCursorQuery, RealDto } from './dtos.js';

      const Filter = createGatewayErrorFilter({
        service: 'ts-fixture',
        map: () => undefined,
      });

      @Controller()
      @UseFilters(new Filter())
      export class GoodController {
        @MessagePattern('ts.good.dto')
        dto(@Payload() input: RealDto) {
          return { isInstance: input instanceof RealDto, name: input.name };
        }

        @MessagePattern('ts.good.cursor')
        cursor(@Payload() query: RealCursorQuery) {
          return {
            isInstance: query instanceof RealCursorQuery,
            limit: query.limit,
            sort: query.sort,
          };
        }
      }

      @Module({
        imports: [GatewayRpcModule.forRoot()],
        controllers: [GoodController],
      })
      export class App {}
    `,
  });

  try {
    const failingCases = [
      [
        'bad-import-type.js',
        /ImportTypeController\.handle \(pattern: ts\.importType\).*concrete DTO class/,
      ],
      [
        'bad-interface.js',
        /InterfaceController\.handle \(pattern: ts\.interface\).*concrete DTO class/,
      ],
      [
        'bad-type-alias.js',
        /TypeAliasController\.handle \(pattern: ts\.typeAlias\).*concrete DTO class/,
      ],
      [
        'bad-partial.js',
        /PartialController\.handle \(pattern: ts\.partial\).*concrete DTO class/,
      ],
      [
        'bad-pick.js',
        /PickController\.handle \(pattern: ts\.pick\).*concrete DTO class/,
      ],
      [
        'bad-omit.js',
        /OmitController\.handle \(pattern: ts\.omit\).*concrete DTO class/,
      ],
      [
        'bad-instance-type.js',
        /InstanceTypeController\.handle \(pattern: ts\.instanceType\).*concrete DTO class/,
      ],
    ];

    for (const [file, pattern] of failingCases) {
      const { App } = require(path.join(fixtures.outDir, file));
      await assert.rejects(
        NestFactory.createMicroservice(App, {
          transport: Transport.TCP,
          options: { host: '127.0.0.1', port: 0 },
          logger: false,
          abortOnError: false,
        }),
        pattern,
        `Expected startup failure for compiled TS fixture ${file}`,
      );
    }

    // Valid value-imported DTOs succeed and validate live TCP requests
    const { App: GoodApp } = require(
      path.join(fixtures.outDir, 'good-value-import.js'),
    );
    const app = await NestFactory.createMicroservice(GoodApp, {
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port: 0 },
      logger: false,
      abortOnError: false,
    });
    await app.listen();
    const port = app.unwrap().address().port;
    const client = ClientProxyFactory.create({
      transport: Transport.TCP,
      options: { host: '127.0.0.1', port },
    });
    try {
      assert.deepEqual(
        await firstValueFrom(
          client.send('ts.good.dto', { name: 'hello', requestId: 'r-1' }),
        ),
        { isInstance: true, name: 'hello' },
      );
      await assert.rejects(
        firstValueFrom(
          client.send('ts.good.dto', {
            name: 'hello',
            extra: 1,
            requestId: 'r-1',
          }),
        ),
        (e) =>
          e.statusCode === 400 &&
          e.code === 'VALIDATION_ERROR' &&
          assert.deepEqual(e.details.fields, ['extra']) === undefined,
      );
      assert.deepEqual(
        await firstValueFrom(
          client.send('ts.good.cursor', { limit: '25', requestId: 'r-2' }),
        ),
        { isInstance: true, limit: 25, sort: 'createdAt' },
      );
    } finally {
      client.close();
      await app.close();
    }
  } finally {
    fixtures.cleanup();
  }
});

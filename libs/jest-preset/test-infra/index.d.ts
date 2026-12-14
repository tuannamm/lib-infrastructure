export type TestInfraService =
  | 'mongo'
  | 'rabbitmq'
  | 'redis'
  | 'keycloak'
  | 'centrifugo'
  | 'minio';

export type TestInfraMode = 'auto' | 'shared' | 'disposable';

export interface SharedInfraConfig {
  readonly host: string;
  readonly mongoPort: number;
  readonly mongoReplicaSet: string;
  readonly mongoUri: string;
  readonly rabbitmqPort: number;
  readonly rabbitmqManagementPort: number;
  readonly rabbitmqUser: string;
  readonly rabbitmqPassword: string;
  readonly rabbitmqUri: string;
  readonly rabbitmqManagementUrl: string;
  readonly redisPort: number;
  readonly redisUri: string;
  readonly keycloakPort: number;
  readonly keycloakUrl: string;
  readonly keycloakAdminUser: string;
  readonly keycloakAdminPassword: string;
  readonly centrifugoPort: number;
  readonly centrifugoHttpUrl: string;
  readonly centrifugoApiUrl: string;
  readonly centrifugoWsUrl: string;
  readonly centrifugoApiKey: string;
  readonly centrifugoHmacSecret: string;
  readonly minioPort: number;
  readonly minioEndpoint: string;
  readonly minioAccessKey: string;
  readonly minioSecretKey: string;
  readonly minioRegion: string;
}

export interface AcquireTestInfraOptions {
  readonly project: string;
  readonly suite?: string;
  readonly services: readonly TestInfraService[];
  readonly mode?: TestInfraMode;
  readonly timeoutMs?: number;
  readonly mongo?: {
    readonly image?: string;
    readonly replicaSet?: string;
  };
  readonly centrifugo?: {
    readonly jwksUrl?: string;
    readonly issuer?: string;
    readonly audience?: string;
    readonly insecureSkipJwksSafetyCheck?: boolean;
    readonly apiKey?: string;
    readonly hmacSecret?: string;
  };
  readonly minio?: {
    readonly image?: string;
    readonly accessKey?: string;
    readonly secretKey?: string;
    readonly region?: string;
  };
}

export interface MongoScope {
  readonly shared: boolean;
  readonly baseUri: string;
  readonly replicaSet: string;
  readonly dbName: string;
  readonly uri: string;
  databaseName(subName?: string): string;
  databaseUri(subName?: string): string;
  trackDatabase(name: string): string;
  readonly trackedDatabases: readonly string[];
}

export interface RabbitMQScope {
  readonly shared: boolean;
  readonly vhost: string;
  readonly baseUri: string;
  readonly uri: string;
  readonly managementUrl: string;
  readonly user: string;
  readonly password: string;
}

export interface RedisScope {
  readonly shared: boolean;
  readonly uri: string;
  readonly keyPrefix: string;
  key(suffix: string): string;
}

export interface KeycloakScope {
  readonly shared: boolean;
  readonly url: string;
  readonly adminUser: string;
  readonly adminPassword: string;
  readonly realmPrefix: string;
  realmName(suffix?: string): string;
  trackRealm(realm: string): string;
}

export interface CentrifugoScope {
  readonly shared: boolean;
  readonly httpUrl: string;
  readonly apiUrl: string;
  readonly wsUrl: string;
  readonly apiKey: string;
  readonly hmacSecret?: string;
  readonly channelPrefix: string;
  readonly namespacePrefix: string;
  userChannel(userId: string): string;
  channel(name: string): string;
  trackChannel(ch: string): string;
  signClientToken(
    sub: string,
    options?: {
      readonly ttlSeconds?: number;
      readonly channels?: readonly string[];
    },
  ): string;
}

export interface MinioScope {
  readonly shared: boolean;
  readonly endpoint: string;
  readonly accessKey: string;
  readonly secretKey: string;
  readonly region: string;
  readonly bucket: string;
  bucketName(subName?: string): string;
  createBucket(name?: string): Promise<string>;
  trackBucket(name: string): string;
  readonly trackedBuckets: readonly string[];
}

export interface TestInfraScope {
  readonly scopeId: string;
  readonly mode: 'shared' | 'disposable' | 'mixed';
  readonly mongo?: MongoScope;
  readonly rabbitmq?: RabbitMQScope;
  readonly redis?: RedisScope;
  readonly keycloak?: KeycloakScope;
  readonly centrifugo?: CentrifugoScope;
  readonly minio?: MinioScope;
  cleanup(): Promise<void>;
}

export const ALL_SERVICES: readonly TestInfraService[];

export const SHARED_CONTAINERS: Readonly<Record<TestInfraService, string>>;

export function getSharedInfraConfig(
  env?: NodeJS.ProcessEnv,
): SharedInfraConfig;

export function isSharedServiceReady(
  service: TestInfraService,
  config?: SharedInfraConfig,
  timeoutMs?: number,
): Promise<boolean>;

export function buildScopeId(
  project: string,
  suite?: string,
  randomHex?: string,
): string;

export function buildMongoDbName(scopeId: string, subName?: string): string;

export function buildMinioBucketName(scopeId: string, subName?: string): string;

export function withMongoDatabaseName(baseUri: string, dbName: string): string;

export function withRabbitMQVhost(baseUri: string, vhost: string): string;

export function acquireTestInfra(
  options: AcquireTestInfraOptions,
): Promise<TestInfraScope>;

export function reapExpiredTestScopes(options?: {
  readonly directory?: string;
  readonly now?: number;
}): Promise<{ removed: string[]; retained: string[] }>;

export function withTestInfra<T>(
  options: AcquireTestInfraOptions,
  fn: (scope: TestInfraScope) => Promise<T>,
): Promise<T>;

export interface TestIndexSpec {
  readonly collection: string;
  readonly keys: Record<string, 1 | -1>;
  readonly options?: Record<string, unknown>;
}

interface IndexableDb {
  collection(name: string): { createIndex(keys: never, options?: never): Promise<unknown> };
}

/** Test-only helper: create the indexes a suite needs, since services create none at runtime. */
export function createTestIndexes(
  db: IndexableDb | { readonly db?: IndexableDb },
  specs: readonly TestIndexSpec[],
): Promise<void>;

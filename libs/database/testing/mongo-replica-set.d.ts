export interface StartMongoReplicaSetOptions {
  image?: string;
  replicaSet?: string;
  username?: string;
  password?: string;
  authSource?: string;
  timeoutMs?: number;
  label?: string;
}

export interface MongoReplicaSetHandle {
  containerId: string;
  port: number;
  replicaSet: string;
  uri: string;
  stop(): Promise<void>;
}

export interface BuildReplicaSetUriOptions {
  host?: string;
  port: number;
  replicaSet?: string;
  username?: string;
  password?: string;
  authSource?: string;
  dbName?: string;
}

export function buildReplicaSetUri(options: BuildReplicaSetUriOptions): string;
export function withDatabaseName(baseUri: string, dbName: string): string;
export function startMongoReplicaSet(
  options?: StartMongoReplicaSetOptions,
): Promise<MongoReplicaSetHandle>;
export function stopMongoReplicaSet(containerId?: string): Promise<void>;
export function createMongoReplicaSetGlobalSetup(
  options?: StartMongoReplicaSetOptions & { envVar?: string },
): () => Promise<void>;
export function createMongoReplicaSetGlobalTeardown(): () => Promise<void>;

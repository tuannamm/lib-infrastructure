import {
  Module,
  type DynamicModule,
  type Type,
  type ModuleMetadata,
} from '@nestjs/common';
import { getConnectionToken } from '@nestjs/mongoose';
import { MongoDBRepository, REPOSITORY_CONNECTION, REPOSITORY_COLLECTIONS } from './mongodb.repository';
import { validateCollection } from './entity';
import { validateConnectionName } from './options';

@Module({})
class MongoDBRepositoriesModule {}

export interface MongoDBFeatureOptions extends Pick<ModuleMetadata, 'imports'> {
  connectionName?: string;
}

/** Override the entity's collection for this repository's shared connection. */
export interface MongoDBRepositoryRegistration {
  repository: Type<MongoDBRepository<any>>;
  collection: string;
}

export type MongoDBFeatureRepository =
  | Type<MongoDBRepository<any>>
  | MongoDBRepositoryRegistration;

export function registerRepositories(
  repositories: MongoDBFeatureRepository[],
  options: string | MongoDBFeatureOptions = {},
): DynamicModule {
  const { connectionName, imports } =
    typeof options === 'string' ? { connectionName: options } : options;
  validateConnectionName(connectionName);
  const collections = new Map<Type, string>();
  const unique: Type<MongoDBRepository<any>>[] = [];
  for (const registration of repositories) {
    const repository = typeof registration === 'function' ? registration : registration.repository;
    if (!(repository.prototype instanceof MongoDBRepository)) {
      throw new Error('Repositories must extend MongoDBRepository');
    }
    if (typeof registration !== 'function') {
      validateCollection(registration.collection);
      if (collections.has(repository) && collections.get(repository) !== registration.collection) {
        throw new Error('Conflicting collections registered for the same MongoDB repository');
      }
      collections.set(repository, registration.collection);
    }
    if (!unique.includes(repository)) unique.push(repository);
  }
  return {
    module: MongoDBRepositoriesModule,
    imports,
    providers: [
      {
        provide: REPOSITORY_CONNECTION,
        useExisting: getConnectionToken(connectionName),
      },
      { provide: REPOSITORY_COLLECTIONS, useValue: collections },
      ...unique,
    ],
    exports: unique,
  };
}

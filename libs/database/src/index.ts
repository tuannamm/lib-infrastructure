export { DatabaseModule } from './lib/database.module';
export {
  UnitOfWork,
  getUnitOfWorkToken,
  type UnitOfWorkOptions,
} from './lib/unit-of-work';
export type {
  MongoDBFeatureOptions,
  MongoDBFeatureRepository,
  MongoDBRepositoryRegistration,
} from './lib/repositories.module';
export { Entity, Field, getEntityDefinition, type EntityOptions } from './lib/entity';
export {
  MongoDBRepository,
  type MongoDBDatabase,
  type MongoDBDocument,
  type MongoDBFindOptions,
} from './lib/mongodb.repository';
export {
  DatabaseValidationError,
  DatabaseConflictError,
} from './lib/database-error';
export { getConnectionToken as getDatabaseConnectionToken } from '@nestjs/mongoose';
export type { Connection as DatabaseConnection } from 'mongoose';
export { createDatabaseIndicator } from './lib/indicator';
export type { DatabaseOptions, DatabaseAsyncOptions } from './lib/options';
export { DatabaseError } from './lib/database-error';
export {
  paginate,
  MAX_FLAT_OR_BRANCHES,
  type PaginateOptions,
} from './lib/paginate';
export {
  assertIndexedList,
  DEFAULT_OR_KEY_ALLOWANCE,
  type AssertIndexedListOptions,
} from './lib/assert-indexed-list';

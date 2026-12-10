import 'reflect-metadata';
import type { Type } from '@nestjs/common';
import { Schema as MongooseSchema, SchemaFactory } from '@nestjs/mongoose';
import type { Schema, SchemaOptions, IndexDefinition, IndexOptions } from 'mongoose';

const ENTITY = Symbol('MongoDBEntity');
const schemas = new WeakMap<Type, Map<string, Schema>>();

export interface EntityOptions extends Omit<SchemaOptions, 'collection'> {
  collection?: string;
  indexes?: { fields: IndexDefinition; options?: IndexOptions }[];
}

export function validateCollection(collection: string): void {
  if (
    typeof collection !== 'string' ||
    !collection.trim() ||
    collection.includes('\0') ||
    collection.startsWith('system.')
  ) {
    throw new Error('Invalid entity collection');
  }
}

/** Collection names are explicit; Mongoose pluralization is never used. */
export function Entity(options: EntityOptions = {}): ClassDecorator {
  if (options.collection !== undefined) validateCollection(options.collection);
  return (target) => {
    const { indexes, ...schemaOptions } = options;
    const resolved = { bufferCommands: false, ...schemaOptions };
    Reflect.defineMetadata(ENTITY, { ...resolved, indexes }, target);
    MongooseSchema(resolved)(target);
  };
}

export function getEntityDefinition<T>(entity: Type<T>, collectionOverride?: string) {
  const options = Reflect.getOwnMetadata(ENTITY, entity) as
    EntityOptions | undefined;
  if (!options)
    throw new Error('Repository entity must have an @Entity decorator');
  const collection = collectionOverride ?? options.collection;
  if (collection === undefined)
    throw new Error('Entity collection must be supplied at repository registration');
  validateCollection(collection);
  let definitions = schemas.get(entity);
  if (!definitions) schemas.set(entity, (definitions = new Map()));
  let schema = definitions.get(collection);
  if (!schema) {
    schema = SchemaFactory.createForClass(entity);
    schema.set('collection', collection);
    for (const index of options.indexes ?? []) {
      schema.index(index.fields, index.options);
    }
    definitions.set(collection, schema);
  }
  return { collection, schema: schema as Schema<T> };
}

export { Prop as Field } from '@nestjs/mongoose';

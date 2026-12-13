import { currentTraceContext } from '@lib-infrastructure/observability';
import { Inject, Injectable } from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import { isValidEventActor } from '@lib-infrastructure/core';
import { getDatabaseConnectionToken, getUnitOfWorkToken, type DatabaseConnection, type UnitOfWork } from '@lib-infrastructure/database';
import { commandPattern } from '@lib-infrastructure/rabbitmq';
import { Types } from 'mongoose';
import { BaseCommand } from './base-command';
import { CommandRegistry } from './command-registry';
import { EVENT_PUBLISH_OPTIONS, OUTBOX_COLLECTION, type CommandEnvelope, type OutboxRecord, type ResolvedEventPublishOptions } from './contracts';
import { CommandOutsideTransactionError, CommandValidationError, EventValidationError } from './errors';
import { validateEventData } from './validate-data';

@Injectable()
export class CommandBus {
  constructor(
    @Inject(EVENT_PUBLISH_OPTIONS) private readonly options: ResolvedEventPublishOptions,
    private readonly registry: CommandRegistry,
    private readonly moduleRef: ModuleRef,
  ) {}
  /** Synchronously validates and enlists an outbox insert before commit; awaiting is unnecessary. */
  send<T>(command: BaseCommand<T>): void {
    const meta = this.registry.getMetadata(command.constructor);
    if (!meta) throw new Error('Command is not registered via CommandPublishModule.forFeature()');
    let uow: UnitOfWork | undefined;
    try { uow = this.moduleRef.get(getUnitOfWorkToken(this.options.connectionName), { strict: false }); } catch { /* Report the transaction error below. */ }
    if (!uow?.inTransaction() || !uow.currentSession()) throw new CommandOutsideTransactionError();
    let data: Record<string, unknown>;
    try { data = validateEventData(command.constructor.name, meta.data, command.data); }
    catch (error) {
      if (error instanceof EventValidationError) throw new CommandValidationError(command.constructor.name, error.fields);
      throw new CommandValidationError(command.constructor.name, ['data']);
    }
    if (!isValidEventActor(command.actor)) throw new CommandValidationError(command.constructor.name, ['actor']);
    const envelope: CommandEnvelope = {
      id: command.id, pattern: meta.pattern, version: meta.version,
      source: this.registry.source, target: meta.target,
      occurredAt: command.occurredAt, correlationId: command.correlationId,
      ...(command.causationId !== undefined ? { causationId: command.causationId } : {}),
      actor: { type: command.actor.type, id: command.actor.id }, data,
    };
    try {
      commandPattern(envelope);
    } catch {
      throw new CommandValidationError(command.constructor.name, ['envelope']);
    }
    const now = new Date();
    const record: OutboxRecord = {
      traceContext: currentTraceContext(),
      _id: envelope.id, seq: new Types.ObjectId(), kind: 'command',
      source: this.registry.source, destination: this.registry.queueFor(meta.target),
      routingKey: this.registry.queueFor(meta.target), envelope,
      status: 'pending', attempts: 0, nextAttemptAt: now, lastError: null,
      lockedBy: null, lockedUntil: null, createdAt: now, publishedAt: null,
    };
    uow.beforeCommit(async () => {
      const session = uow.currentSession();
      if (!uow.inTransaction() || !session) throw new CommandOutsideTransactionError();
      const connection = this.moduleRef.get<DatabaseConnection>(getDatabaseConnectionToken(this.options.connectionName), { strict: false });
      if (!connection?.db) throw new Error('Database connection is not available for command outbox insertion');
      await connection.db.collection<OutboxRecord>(OUTBOX_COLLECTION).insertOne(record, { session });
    });
  }
}

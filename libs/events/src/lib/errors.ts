export class EventOutsideTransactionError extends Error {
  constructor(eventName?: string) {
    super(
      eventName
        ? `Integration event "${eventName}" must be published inside an active UnitOfWork transaction`
        : 'Integration event must be published inside an active UnitOfWork transaction',
    );
    this.name = 'EventOutsideTransactionError';
  }
}

export class EventValidationError extends Error {
  constructor(
    readonly eventName: string,
    readonly fields: readonly string[],
    detail?: string,
  ) {
    super(
      detail
        ? `Invalid data for integration event "${eventName}": ${detail}`
        : `Invalid data for integration event "${eventName}" (${fields.join(', ')})`,
    );
    this.name = 'EventValidationError';
  }
}

/** A declared table that events cannot be recorded for, for example one without a single key. */
export class TableSetupError extends Error {
  constructor(
    readonly table: string,
    problem: string,
  ) {
    super(`Table "${table}": ${problem}`);
    this.name = "TableSetupError";
  }
}

/** The file was written by version 0.1, which stored rows as JSON in tables of its own. */
export class OldDatabaseError extends Error {
  constructor() {
    super(
      `This database was written by event-sourced-sqlite 0.1, which kept rows as JSON. ` +
        `Copy the rows into your own tables first. The README shows how.`,
    );
    this.name = "OldDatabaseError";
  }
}

/** Another connection held the write lock for too long. */
export class DatabaseBusyError extends Error {
  constructor(cause: unknown) {
    super("Another connection kept the database locked.", { cause });
    this.name = "DatabaseBusyError";
  }
}

/** Another sync of this file is still running, for example in a background task. */
export class SyncBusyError extends Error {
  constructor() {
    super("Another sync of this database is still running.");
    this.name = "SyncBusyError";
  }
}

/** This sync stood still for so long that another one took over. Nothing more was stored. */
export class SyncLockLostError extends Error {
  constructor() {
    super("Another sync of this database took over.");
    this.name = "SyncLockLostError";
  }
}

/** The server is not the one this device last synced with. Nothing was sent or applied. */
export class BackendMismatchError extends Error {
  constructor(
    readonly expected: string,
    readonly received: string | null,
  ) {
    super(
      `Sync backend changed (was "${expected}", now "${received ?? "not reported"}"). ` +
        `Nothing was applied from it, and unsynced changes are still queued.`,
    );
    this.name = "BackendMismatchError";
  }
}

export class PullPageLimitError extends Error {
  constructor(readonly pages: number) {
    super(`Pull stopped after ${pages} pages and the server still reports more.`);
    this.name = "PullPageLimitError";
  }
}

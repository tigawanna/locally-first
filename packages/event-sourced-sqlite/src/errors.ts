import type { RowKey } from "./types";

export class RowAlreadyExistsError extends Error {
  constructor(
    readonly collectionId: string,
    readonly key: RowKey,
  ) {
    super(`A row with key ${JSON.stringify(key)} already exists in "${collectionId}".`);
    this.name = "RowAlreadyExistsError";
  }
}

export class RowNotFoundError extends Error {
  constructor(
    readonly collectionId: string,
    readonly key: RowKey,
  ) {
    super(`No row with key ${JSON.stringify(key)} in "${collectionId}".`);
    this.name = "RowNotFoundError";
  }
}

export class UnknownCollectionError extends Error {
  constructor(readonly collectionId: string) {
    super(`"${collectionId}" is not a declared collection.`);
    this.name = "UnknownCollectionError";
  }
}

/** A row that would not survive being stored as JSON, for example one holding a `Date`. */
export class RowNotJsonError extends Error {
  constructor(readonly path: string) {
    super(`Rows are stored as JSON, and the value at ${path} would be changed or lost.`);
    this.name = "RowNotJsonError";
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

/** Wire types. Structurally identical to those of `event-sourced-collection`. */

export type MutationType = "insert" | "update" | "delete";
export type RowKey = string | number;
export type JsonRow = Record<string, unknown>;

export type OutboundEvent = {
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: RowKey;
  payload: JsonRow;
  previous?: JsonRow | null;
  txId: string;
  clientId: string;
  schemaVersion: number;
  baseVersion: string | null;
  timestamp: number;
  compaction?: boolean;
  compactedAt?: number | null;
};

export type ServerEvent = {
  globalSeq: number;
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: RowKey;
  payload: JsonRow;
  previous?: JsonRow | null;
  txId?: string | null;
  clientId?: string | null;
  schemaVersion?: number;
  timestamp: number;
  cursor: string;
};

export type PushConfirmation = { eventId: string; globalSeq: number };
export type PushFailure = {
  eventId: string;
  message: string;
  code?: string;
  retryable?: boolean;
};
export type PushResponse = {
  confirmed: ReadonlyArray<PushConfirmation>;
  failed?: ReadonlyArray<PushFailure>;
  backendId?: string;
};
export type PullResponse = {
  events: ReadonlyArray<ServerEvent>;
  cursor: string;
  hasMore: boolean;
  backendId?: string;
};

export type SyncRequestOptions = { signal?: AbortSignal };

export type SyncTransport = {
  push: (
    events: ReadonlyArray<OutboundEvent>,
    options?: SyncRequestOptions,
  ) => Promise<PushResponse | ReadonlyArray<PushConfirmation>>;
  /** Events strictly after `since`, oldest first. */
  pull: (since: number, options?: SyncRequestOptions) => Promise<PullResponse>;
};

/**
 * `fail` (default) stops before anything is sent or applied. `resetCursor`
 * rebuilds this device from its own event history and the new server. `ignore`
 * carries on with the old cursor.
 */
export type BackendMismatchPolicy = "fail" | "resetCursor" | "ignore";

export type RetryOptions = {
  /** Answers from the server before an event is dead-lettered. Default 8. */
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
};

/** `"createdAt"`, a nested path `"externalIds.catalog"`, or several fields in order. */
export type IndexDefinition = string | ReadonlyArray<string>;

export type CollectionDefinition<TRow extends object = JsonRow> = {
  /**
   * The field that holds the key, or a function of the row. Prefer the field
   * name: queries on that field then use the primary key.
   */
  key: (keyof TRow & string) | ((row: TRow) => RowKey);
  indexes?: ReadonlyArray<IndexDefinition>;
  /** Stored on this device only: no events are written, pulled events are ignored. */
  localOnly?: boolean;
};

export type Mutation =
  | { type: "insert"; collectionId: string; row: object }
  /** `changes` replaces top-level fields of the stored row. `undefined` removes a field. */
  | { type: "update"; collectionId: string; key: RowKey; changes: object }
  | { type: "delete"; collectionId: string; key: RowKey };

/** The committed state of one row. `row` is `null` when the row was deleted. */
export type RowChange = { key: RowKey; row: JsonRow | null };

export type CommittedChanges = {
  origin: "local" | "remote" | "reset";
  /** `null` when any row may have changed (a reset). */
  collections: ReadonlyMap<string, ReadonlyArray<RowChange>> | null;
};

export type OutboxEvent = {
  eventId: string;
  collectionId: string;
  type: MutationType;
  key: RowKey;
  payload: JsonRow;
  previous: JsonRow | null;
  txId: string;
  clientId: string;
  schemaVersion: number;
  baseVersion: string | null;
  timestamp: number;
  localSeq: number;
  globalSeq: number | null;
  isSynced: boolean;
  /** The server may have this event although its answer never arrived. */
  maybeSent: boolean;
  attemptCount: number;
  nextAttemptAt: number | null;
  lastError: string | null;
  compactedAt: number | null;
};

export type DeadLetterReason = "rejected" | "conflict" | "maxAttemptsExceeded" | "replayFailed";

export type DeadLetter = {
  eventId: string;
  direction: "outbound" | "inbound";
  reason: DeadLetterReason;
  message: string;
  code: string | null;
  failedAt: number;
  attemptCount: number;
  collectionId: string;
  type: MutationType;
  key: RowKey;
  payload: JsonRow;
  previous: JsonRow | null;
  baseVersion: string | null;
  timestamp: number;
  globalSeq: number | null;
};

/** Why a pulled event is stored but not applied yet. */
export type ParkedReason = "pendingLocal" | "unknownCollection" | "newerSchema";

export type SyncResult = {
  /** Events the server confirmed. */
  pushed: number;
  /** Events received from the server, own echoes included. */
  pulled: number;
  /** Rows changed by pulled events. */
  applied: number;
  /** Events held back: local edits pending, unknown collection, or a newer schema. */
  parked: number;
  deadLettered: number;
  /** A push that could not reach the server. The pull still ran. */
  pushError?: Error;
};

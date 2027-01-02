/** Wire types. Structurally identical to those of `event-sourced-collection`. */

export type MutationType = "insert" | "update" | "delete";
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
 * keeps every row and moves this device to the new server: its own edits are
 * sent again, then rows the server does not have. `ignore` carries on with the
 * old cursor.
 */
export type BackendMismatchPolicy = "fail" | "resetCursor" | "ignore";

export type RetryOptions = {
  /** Answers from the server before an event is dead-lettered. Default 8. */
  maxAttempts?: number;
  baseDelayMs?: number;
  maxDelayMs?: number;
};

export type RowKey = string | number;

/** The keys of the rows one commit changed, by collection. */
export type CommittedChanges = {
  origin: "local" | "remote";
  collections: ReadonlyMap<string, ReadonlyArray<RowKey>>;
};

/** A local change the server has not confirmed. */
export type PendingEvent = {
  /** Given when the event is about to be sent for the first time. */
  eventId: string | null;
  collectionId: string;
  type: MutationType;
  key: RowKey;
  payload: JsonRow;
  previous: JsonRow | null;
  txId: string | null;
  schemaVersion: number;
  baseVersion: string | null;
  timestamp: number;
  localSeq: number;
  attemptCount: number;
  nextAttemptAt: number | null;
  lastError: string | null;
  compactedAt: number | null;
};

/** The same, once it has an id and may have reached the server. */
export type OutboxEvent = PendingEvent & { eventId: string; txId: string };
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

/**
 * Why a pulled event is stored but not applied yet. `constraint`: SQLite refused
 * the row, for example because its parent has not arrived.
 */
export type HeldBackReason = "pendingLocal" | "unknownCollection" | "newerSchema" | "constraint";

export type HeldBackEvent = {
  reason: HeldBackReason;
  /** What SQLite said, for `constraint`. */
  message: string | null;
  event: ServerEvent;
};

export type SyncResult = {
  /** Events the server confirmed. */
  pushed: number;
  /** Events received from the server, own echoes included. */
  pulled: number;
  /** Rows changed by pulled events. */
  applied: number;
  /** Pulled events that wait: see `heldBackEvents()`. */
  heldBack: number;
  deadLettered: number;
  /** A push that could not reach the server. The pull still ran. */
  pushError?: Error;
};

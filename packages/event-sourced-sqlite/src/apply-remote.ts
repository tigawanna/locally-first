import { type EventLogDatabase, run, type SqlRow, type Steps } from "./database";
import { confirmEvents } from "./outbox";
import { quoteIdentifier, quoteText, selectForMany } from "./sql-text";
import { storedKey, storedValueSql, type SyncedTable } from "./tables";
import type { HeldBackReason, JsonRow, RowKey, ServerEvent } from "./types";

export type ApplyContext = {
  database: EventLogDatabase;
  /** By collection id. */
  tables: ReadonlyMap<string, SyncedTable>;
  eventSchemaVersion: number;
  /** Turns an event written by an older app version into the current row shape. */
  upcast?: (event: ServerEvent) => JsonRow;
  now: () => number;
};

export type AppliedRows = Map<string, RowKey[]>;
export type ApplyResult = { rows: AppliedRows; heldBack: number; deadLettered: number };

/** What the events of one row come down to. */
type RowPlan = {
  table: SyncedTable;
  key: RowKey;
  /** The newest event, which the row contains once it is written. */
  event: ServerEvent;
  /** `null` deletes the row. */
  payload: JsonRow | null;
};

type HeldBack = {
  event: ServerEvent;
  /** As the table stores it, when this app has the table. */
  key: RowKey;
  reason: HeldBackReason;
  message: string | null;
};

/**
 * How rows are written. `bulk` writes all rows of a table at once and leaves
 * foreign keys to the commit. When SQLite refuses that, `rowByRow` finds the
 * rows to hold back. `checked` also looks for broken references after every row,
 * for foreign keys that are only enforced at commit.
 */
const writeModes = ["bulk", "rowByRow", "checked"] as const;
type WriteMode = (typeof writeModes)[number];

/** An error of a statement that writes the app's rows, so it can be tried another way. */
class RowsRefusedError extends Error {
  constructor(cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause), { cause });
  }
}

/** Own events that reached the server although this device never got the answer. */
function* confirmOwnEvents(events: ReadonlyArray<ServerEvent>): Steps<void> {
  const globalSeqById = new Map(events.map((event) => [event.eventId, event.globalSeq]));
  const unconfirmed = yield* selectForMany<{ event_id: string }>(
    `SELECT o.event_id FROM wanted CROSS JOIN es_outbox o ON o.event_id = wanted.value
     WHERE o.is_synced = 0`,
    [...globalSeqById.keys()],
  );
  yield* confirmEvents(
    unconfirmed.map(({ event_id }) => ({
      eventId: event_id,
      globalSeq: globalSeqById.get(event_id)!,
    })),
  );
}

type RowStates = {
  /** The newest server event each row contains. */
  watermarks: Map<RowKey, number>;
  /** Rows with local events the server has not confirmed. */
  pendingKeys: Set<RowKey>;
};

function* readRowStates(collectionId: string, keys: ReadonlyArray<RowKey>): Steps<RowStates> {
  const versions = yield* selectForMany<{ key: RowKey; global_seq: number }>(
    `SELECT v.key, v.global_seq FROM wanted
     CROSS JOIN es_rowversions v ON v.collection_id = ? AND v.key = wanted.value`,
    keys,
    [collectionId],
  );
  const pending = yield* selectForMany<{ key: RowKey }>(
    `SELECT DISTINCT o.key FROM wanted CROSS JOIN es_outbox o INDEXED BY es_outbox_pending
     ON o.collection_id = ? AND o.key = wanted.value AND o.is_synced = 0`,
    keys,
    [collectionId],
  );
  return {
    watermarks: new Map(versions.map((row) => [row.key, row.global_seq])),
    pendingKeys: new Set(pending.map((row) => row.key)),
  };
}

type ChunkPlan = { rows: RowPlan[]; heldBack: HeldBack[]; deadLettered: number };

/**
 * Decides what each event does. A row with unconfirmed local events keeps
 * showing them: the server will order them after everything it has now. The
 * remote event waits in `es_inbox` in case the server refuses the local one.
 */
function* planEvents(context: ApplyContext, events: ReadonlyArray<ServerEvent>): Steps<ChunkPlan> {
  const { tables, eventSchemaVersion, upcast, now } = context;
  const keysByCollection = new Map<string, Set<RowKey>>();
  for (const event of events) {
    const table = tables.get(event.collectionId);
    if (!table) continue;
    const keys = keysByCollection.get(event.collectionId) ?? new Set();
    keysByCollection.set(event.collectionId, keys.add(storedKey(table, event.key)));
  }
  const statesByCollection = new Map<string, RowStates>();
  for (const [collectionId, keys] of keysByCollection) {
    statesByCollection.set(collectionId, yield* readRowStates(collectionId, [...keys]));
  }

  const plans = new Map<string, Map<RowKey, RowPlan>>();
  const heldBack: HeldBack[] = [];
  let deadLettered = 0;
  for (const event of events) {
    const table = tables.get(event.collectionId);
    if (!table) {
      heldBack.push({ event, key: event.key, reason: "unknownCollection", message: null });
      continue;
    }
    const key = storedKey(table, event.key);
    const { watermarks, pendingKeys } = statesByCollection.get(event.collectionId)!;
    if ((watermarks.get(key) ?? 0) >= event.globalSeq) continue;
    if (pendingKeys.has(key)) {
      heldBack.push({ event, key, reason: "pendingLocal", message: null });
      continue;
    }
    const schemaVersion = event.schemaVersion ?? 1;
    if (schemaVersion > eventSchemaVersion) {
      heldBack.push({ event, key, reason: "newerSchema", message: null });
      continue;
    }

    let payload: JsonRow | null = event.payload;
    if (schemaVersion < eventSchemaVersion && upcast) {
      try {
        payload = upcast(event);
      } catch (error) {
        yield* storeInboundDeadLetter(event, error, now());
        deadLettered += 1;
        continue;
      }
    }
    const rows = plans.get(event.collectionId) ?? new Map<RowKey, RowPlan>();
    plans.set(event.collectionId, rows);
    if (event.type === "delete") payload = null;
    // A field that an event does not mention keeps its value, also between two events.
    else payload = { ...rows.get(key)?.payload, ...payload };
    rows.set(key, { table, key, event, payload });
    watermarks.set(key, event.globalSeq);
  }
  return {
    rows: [...plans.values()].flatMap((rows) => [...rows.values()]),
    heldBack,
    deadLettered,
  };
}

function* storeInboundDeadLetter(event: ServerEvent, error: unknown, now: number): Steps<void> {
  const message = error instanceof Error ? error.message : String(error);
  yield* run(
    `INSERT INTO es_deadletter(event_id, direction, reason, message, code, failed_at, attempt_count, event)
     VALUES (?, 'inbound', 'replayFailed', ?, NULL, ?, 1, ?)
     ON CONFLICT(event_id) DO UPDATE SET message = excluded.message,
       failed_at = excluded.failed_at, attempt_count = attempt_count + 1`,
    [event.eventId, message, now, JSON.stringify(event)],
  );
}

function groupBy<T>(items: ReadonlyArray<T>, groupOf: (item: T) => string): T[][] {
  const groups = new Map<string, T[]>();
  for (const item of items) {
    const name = groupOf(item);
    const group = groups.get(name);
    if (group) group.push(item);
    else groups.set(name, [item]);
  }
  return [...groups.values()];
}

/**
 * Keeps the triggers from logging these rows as edits of the app. Rows SQLite
 * changes on its own, such as children it deletes with their parent, are still
 * logged: other devices have to learn about them.
 */
export function* whileApplying(
  rows: ReadonlyArray<Pick<RowPlan, "table" | "key">>,
  write: () => Steps<void>,
): Steps<void> {
  yield* run(
    `INSERT OR IGNORE INTO es_applying(collection_id, key)
     SELECT item.value ->> '$[0]', item.value ->> '$[1]' FROM json_each(?) AS item`,
    [JSON.stringify(rows.map(({ table, key }) => [table.collectionId, key]))],
  );
  yield* write();
  yield* run(`DELETE FROM es_applying`);
}

/** Inserts or updates rows of one table whose payloads have the same fields. */
export function* upsertRows(
  table: SyncedTable,
  rows: ReadonlyArray<{ key: RowKey; payload: JsonRow }>,
): Steps<void> {
  const [first] = rows;
  if (!first) return;
  const items = JSON.stringify(rows.map(({ key, payload }) => ({ k: key, p: payload })));
  const name = quoteIdentifier(table.table);
  const keyName = quoteIdentifier(table.key);
  const itemKey = `item.value ->> '$.k'`;
  const others = table.columns.filter((column) => column.name !== table.key);
  const given = others.filter((column) => Object.hasOwn(first.payload, column.field));
  const givenNames = given.map((column) => quoteIdentifier(column.name));
  const names = [keyName, ...givenNames].join(", ");
  const values = [itemKey, ...given.map(storedValueSql)].join(", ");

  if (given.length === others.length) {
    const updates = givenNames.map((column) => `${column} = excluded.${column}`).join(", ");
    yield* run(
      `INSERT INTO ${name}(${names}) SELECT ${values} FROM json_each(?) AS item WHERE true
       ON CONFLICT(${keyName}) DO ${updates === "" ? "NOTHING" : `UPDATE SET ${updates}`}`,
      [items],
    );
    return;
  }
  // Only some fields. An upsert would check the missing ones against `NOT NULL`
  // although the stored row has them.
  if (given.length > 0) {
    const updates = given.map(
      (column) => `${quoteIdentifier(column.name)} = ${storedValueSql(column)}`,
    );
    yield* run(
      `UPDATE ${name} SET ${updates.join(", ")}
       FROM json_each(?) AS item WHERE ${name}.${keyName} = ${itemKey}`,
      [items],
    );
  }
  yield* run(
    `INSERT INTO ${name}(${names}) SELECT ${values} FROM json_each(?) AS item
     WHERE NOT EXISTS (SELECT 1 FROM ${name} stored WHERE stored.${keyName} = ${itemKey})`,
    [items],
  );
}

export function* deleteRows(table: SyncedTable, keys: ReadonlyArray<RowKey>): Steps<void> {
  yield* run(
    `DELETE FROM ${quoteIdentifier(table.table)}
     WHERE ${quoteIdentifier(table.key)} IN (SELECT value FROM json_each(?))`,
    [JSON.stringify(keys)],
  );
}

type Upsert = RowPlan & { payload: JsonRow };

function isUpsert(row: RowPlan): row is Upsert {
  return row.payload !== null;
}

function* writeInBulk(rows: ReadonlyArray<RowPlan>): Steps<void> {
  // A child may come before its parent. Only the commit has to find both.
  yield* run(`PRAGMA defer_foreign_keys = ON`);
  const upserts = rows.filter(isUpsert);
  if (upserts.length > 0) {
    const sameShape = groupBy(upserts, ({ table, payload }) => {
      const fields = table.columns.map(({ field }) => (Object.hasOwn(payload, field) ? "1" : "0"));
      return `${fields.join("")}${table.collectionId}`;
    });
    yield* whileApplying(upserts, function* () {
      for (const group of sameShape) yield* upsertRows(group[0]!.table, group);
    });
  }
  const deletes = rows.filter((row) => !isUpsert(row));
  if (deletes.length > 0) {
    yield* whileApplying(deletes, function* () {
      for (const group of groupBy(deletes, ({ table }) => table.collectionId)) {
        yield* deleteRows(
          group[0]!.table,
          group.map(({ key }) => key),
        );
      }
    });
  }
}

function* countBrokenReferences(): Steps<number> {
  const [counted] = yield* run<{ total: number }>(
    `SELECT COUNT(*) AS total FROM pragma_foreign_key_check`,
  );
  return counted!.total;
}

/** Writes what SQLite accepts, in any order that works, and returns the rest. */
function* writeRowByRow(
  rows: ReadonlyArray<RowPlan>,
  isChecked: boolean,
): Steps<Array<{ row: RowPlan; message: string }>> {
  let brokenReferences = isChecked ? yield* countBrokenReferences() : 0;
  let refused = rows.map((row) => ({ row, message: "" }));
  for (;;) {
    const refusedAgain: typeof refused = [];
    for (const { row } of refused) {
      yield* run(`SAVEPOINT es_row`);
      let message: string | null = null;
      try {
        yield* whileApplying([row], function* () {
          if (isUpsert(row)) yield* upsertRows(row.table, [row]);
          else yield* deleteRows(row.table, [row.key]);
        });
        if (isChecked) {
          const brokenNow = yield* countBrokenReferences();
          if (brokenNow > brokenReferences) message = "FOREIGN KEY constraint failed";
          else brokenReferences = brokenNow;
        }
      } catch (error) {
        message = error instanceof Error ? error.message : String(error);
      }
      if (message !== null) {
        yield* run(`ROLLBACK TO es_row`);
        refusedAgain.push({ row, message });
      }
      yield* run(`RELEASE es_row`);
    }
    // A row can become possible once another one is there.
    if (refusedAgain.length === 0 || refusedAgain.length === refused.length) return refusedAgain;
    refused = refusedAgain;
  }
}

function* holdBack(events: ReadonlyArray<HeldBack>): Steps<void> {
  if (events.length === 0) return;
  yield* run(
    `INSERT INTO es_inbox(global_seq, collection_id, key, reason, message, event)
     SELECT item.value ->> '$[0]', item.value ->> '$[1]', item.value ->> '$[2]',
       item.value ->> '$[3]', item.value ->> '$[4]', item.value ->> '$[5]'
     FROM json_each(?) AS item WHERE true
     ON CONFLICT(global_seq) DO UPDATE SET reason = excluded.reason, message = excluded.message`,
    [
      JSON.stringify(
        events.map(({ event, key, reason, message }) => [
          event.globalSeq,
          event.collectionId,
          key,
          reason,
          message,
          JSON.stringify(event),
        ]),
      ),
    ],
  );
}

function* applyChunk(
  context: ApplyContext,
  events: ReadonlyArray<ServerEvent>,
  mode: WriteMode,
): Steps<ApplyResult> {
  yield* confirmOwnEvents(events);
  const plan = yield* planEvents(context, events);
  let written = plan.rows;
  const heldBack = [...plan.heldBack];
  if (mode === "bulk") {
    try {
      if (written.length > 0) yield* writeInBulk(written);
    } catch (error) {
      throw new RowsRefusedError(error);
    }
  } else {
    const refused = yield* writeRowByRow(written, mode === "checked");
    const refusedRows = new Set(refused.map(({ row }) => row));
    written = written.filter((row) => !refusedRows.has(row));
    for (const { row, message } of refused) {
      // The merged payload, so that no field of an earlier event is lost.
      const event = { ...row.event, payload: row.payload ?? row.event.payload };
      heldBack.push({ event, key: row.key, reason: "constraint", message });
    }
  }
  if (written.length > 0) {
    yield* run(
      `INSERT INTO es_rowversions(collection_id, key, version, global_seq)
       SELECT item.value ->> '$[0]', item.value ->> '$[1]', item.value ->> '$[2]',
         item.value ->> '$[3]'
       FROM json_each(?) AS item WHERE true
       ON CONFLICT(collection_id, key) DO UPDATE SET
         version = excluded.version, global_seq = excluded.global_seq`,
      [
        JSON.stringify(
          written.map(({ table, key, event }) => [
            table.collectionId,
            key,
            event.eventId,
            event.globalSeq,
          ]),
        ),
      ],
    );
  }
  yield* holdBack(heldBack);

  const rows: AppliedRows = new Map();
  for (const { table, key } of written) {
    const keys = rows.get(table.collectionId);
    if (keys) keys.push(key);
    else rows.set(table.collectionId, [key]);
  }
  return { rows, heldBack: heldBack.length, deadLettered: plan.deadLettered };
}

function isRefusedRow(error: unknown): boolean {
  if (error instanceof RowsRefusedError) return true;
  // Foreign keys that are checked at the commit.
  return error instanceof Error && /constraint/i.test(error.message);
}

export type ApplyRequest = {
  events: ReadonlyArray<ServerEvent>;
  /** Runs first in the same transaction, for example to check that this sync may still write. */
  before?: () => Steps<void>;
  /** Runs last in the same transaction, for example to move the cursor. */
  after?: () => Steps<void>;
  /** Held back events that get another chance together with these. */
  retry?: "sameRows" | HeldBackReason;
};

/** Takes held back events that may work now out of `es_inbox`. */
function* takeHeldBack(
  context: ApplyContext,
  events: ReadonlyArray<ServerEvent>,
  retry: NonNullable<ApplyRequest["retry"]>,
): Steps<ServerEvent[]> {
  let taken: Array<{ event: string }> = [];
  if (retry === "sameRows") {
    // A newer event of the row may only carry some fields, so the older one goes first.
    const [any] = yield* run(`SELECT 1 FROM es_inbox WHERE reason = 'constraint' LIMIT 1`);
    if (!any) return [];
    for (const group of groupBy(events, ({ collectionId }) => collectionId)) {
      const table = context.tables.get(group[0]!.collectionId);
      const keys = group.map(({ key }) => (table ? storedKey(table, key) : key));
      taken.push(
        ...(yield* selectForMany<{ event: string }>(
          `DELETE FROM es_inbox WHERE reason = 'constraint' AND collection_id = ?
             AND key IN (SELECT value FROM wanted) RETURNING event`,
          keys,
          [group[0]!.collectionId],
        )),
      );
    }
  } else {
    let isReady = `reason = ${quoteText(retry)}`;
    if (retry === "pendingLocal") {
      isReady += ` AND NOT EXISTS (SELECT 1 FROM es_outbox o INDEXED BY es_outbox_pending
        WHERE o.collection_id = es_inbox.collection_id AND o.key = es_inbox.key AND o.is_synced = 0)`;
    }
    taken = yield* run<SqlRow & { event: string }>(
      `DELETE FROM es_inbox WHERE ${isReady} RETURNING event`,
    );
  }
  return taken.map(({ event }) => JSON.parse(event) as ServerEvent);
}

/**
 * Applies server events in one transaction. When SQLite refuses a row, the
 * transaction is run again more carefully, and only that row is held back.
 */
export async function applyServerEvents(
  context: ApplyContext,
  request: ApplyRequest,
): Promise<ApplyResult> {
  for (const mode of writeModes) {
    try {
      return await context.database.transaction(function* () {
        if (request.before) yield* request.before();
        let events = request.events;
        if (request.retry) {
          const retried = yield* takeHeldBack(context, events, request.retry);
          if (retried.length > 0) {
            const bySeq = new Map([...retried, ...events].map((event) => [event.globalSeq, event]));
            events = [...bySeq.values()].sort((left, right) => left.globalSeq - right.globalSeq);
          }
        }
        let result: ApplyResult = { rows: new Map(), heldBack: 0, deadLettered: 0 };
        if (events.length > 0) result = yield* applyChunk(context, events, mode);
        if (request.after) yield* request.after();
        return result;
      });
    } catch (error) {
      if (mode === "checked" || !isRefusedRow(error)) throw error;
    }
  }
  throw new Error("The last way of writing rows always returns or throws.");
}

const EVENTS_PER_COMMIT = 250;

/**
 * Splits pulled events into commits that keep the app responsive. One
 * transaction of another device stays whole, and an event that follows a
 * delete of the same row starts a new commit, so it does not inherit its fields.
 */
export function splitIntoCommits(events: ReadonlyArray<ServerEvent>): ServerEvent[][] {
  const commits: ServerEvent[][] = [];
  let commit: ServerEvent[] = [];
  let deletedRows = new Set<string>();
  for (const event of events) {
    const row = JSON.stringify([event.collectionId, String(event.key)]);
    const previous = commit.at(-1);
    const isSameTransaction = event.txId != null && previous?.txId === event.txId;
    const isFull = commit.length >= EVENTS_PER_COMMIT && !isSameTransaction;
    if (previous && (isFull || deletedRows.has(row))) {
      commits.push(commit);
      commit = [];
      deletedRows = new Set();
    }
    commit.push(event);
    if (event.type === "delete") deletedRows.add(row);
  }
  if (commit.length > 0) commits.push(commit);
  return commits;
}

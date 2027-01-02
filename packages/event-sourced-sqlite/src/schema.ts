import { type EventLogDatabase, run, type SqlExecutor, type Steps } from "./database";
import { OldDatabaseError } from "./errors";
import { nowInMilliseconds, quoteIdentifier, quoteText } from "./sql-text";
import { rowAsJsonSql, type SyncedTable } from "./tables";

/**
 * The app owns its tables. The event log only adds triggers to them and keeps
 * its own state here:
 *
 * - `es_outbox`: every local change, in order. `event_id` is `NULL` until the
 *   event is about to be sent. `is_synced = 1` once the server confirmed it.
 * - `es_rowversions`: the newest server event each row already contains.
 * - `es_inbox`: pulled events that cannot be applied yet. Normally empty.
 * - `es_deadletter`: events that will not make progress by themselves.
 * - `es_syncmeta`: one row with identity, cursor, and which sync is running.
 * - `es_applying`: the rows the engine is writing right now. The triggers skip
 *   them. Only filled inside a transaction, so no other connection sees it.
 * - `es_transaction`: the id shared by the events of `events.transaction()`.
 */
const engineTables = [
  `CREATE TABLE IF NOT EXISTS es_outbox (
    local_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT,
    collection_id TEXT NOT NULL,
    type TEXT NOT NULL,
    key NOT NULL,
    payload TEXT NOT NULL,
    previous TEXT,
    tx_id TEXT,
    schema_version INTEGER NOT NULL,
    base_version TEXT,
    timestamp INTEGER NOT NULL,
    global_seq INTEGER,
    is_synced INTEGER NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER,
    last_error TEXT,
    compacted_at INTEGER
  )`,
  `CREATE UNIQUE INDEX IF NOT EXISTS es_outbox_event ON es_outbox(event_id)
    WHERE event_id IS NOT NULL`,
  `CREATE INDEX IF NOT EXISTS es_outbox_pending ON es_outbox(collection_id, key, local_seq)
    WHERE is_synced = 0`,
  `CREATE TABLE IF NOT EXISTS es_rowversions (
    collection_id TEXT NOT NULL,
    key NOT NULL,
    version TEXT NOT NULL,
    global_seq INTEGER NOT NULL,
    PRIMARY KEY (collection_id, key)
  ) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS es_inbox (
    global_seq INTEGER PRIMARY KEY,
    collection_id TEXT NOT NULL,
    key NOT NULL,
    reason TEXT NOT NULL,
    message TEXT,
    event TEXT NOT NULL
  )`,
  `CREATE INDEX IF NOT EXISTS es_inbox_row ON es_inbox(collection_id, key)`,
  `CREATE TABLE IF NOT EXISTS es_deadletter (
    event_id TEXT PRIMARY KEY,
    direction TEXT NOT NULL,
    reason TEXT NOT NULL,
    message TEXT NOT NULL,
    code TEXT,
    failed_at INTEGER NOT NULL,
    attempt_count INTEGER NOT NULL,
    event TEXT NOT NULL
  )`,
  `CREATE TABLE IF NOT EXISTS es_applying (
    collection_id TEXT NOT NULL,
    key NOT NULL,
    PRIMARY KEY (collection_id, key)
  ) WITHOUT ROWID`,
  `CREATE TABLE IF NOT EXISTS es_transaction (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    tx_id TEXT
  )`,
  `INSERT OR IGNORE INTO es_transaction(id) VALUES (1)`,
  `CREATE TABLE IF NOT EXISTS es_syncmeta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    client_id TEXT NOT NULL,
    backend_id TEXT,
    pull_cursor INTEGER NOT NULL DEFAULT 0,
    last_sync_at INTEGER,
    needs_upload INTEGER NOT NULL DEFAULT 0,
    lock_owner TEXT,
    lock_until INTEGER NOT NULL DEFAULT 0
  )`,
  `CREATE TABLE IF NOT EXISTS es_schema (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    fingerprint TEXT NOT NULL,
    migration_version TEXT
  )`,
];

/** Bump when an engine table changes shape. Version 1 stored rows as JSON. */
const LAYOUT_VERSION = 2;
const TRIGGER_PREFIX = "es_log_";

export type LogFormat = { eventSchemaVersion: number; keepPrevious: boolean };

type Trigger = { name: string; sql: string };

/** The triggers that turn every write to a table into an event, whoever makes it. */
export function triggersFor(table: SyncedTable, format: LogFormat): Trigger[] {
  const { collectionId, table: tableName, key, columns } = table;
  const keyColumn = quoteIdentifier(key);
  const on = quoteIdentifier(tableName);

  const isAppWrite = (source: "NEW" | "OLD") =>
    `NOT EXISTS (SELECT 1 FROM es_applying WHERE collection_id = ${quoteText(collectionId)} ` +
    `AND key = ${source}.${keyColumn})`;

  function logEvent(type: string, source: "NEW" | "OLD"): string {
    const payload = rowAsJsonSql(table, source);
    let previous = "NULL";
    if (format.keepPrevious && type === "update") previous = rowAsJsonSql(table, "OLD");
    else if (format.keepPrevious && type === "delete") previous = payload;
    return (
      `INSERT INTO es_outbox(collection_id, type, key, payload, previous, tx_id, schema_version, timestamp) ` +
      `VALUES (${quoteText(collectionId)}, '${type}', ${source}.${keyColumn}, ${payload}, ${previous}, ` +
      `(SELECT tx_id FROM es_transaction), ${format.eventSchemaVersion}, ${nowInMilliseconds});`
    );
  }

  function trigger(name: string, event: string, condition: string, body: string): Trigger {
    const triggerName = `${TRIGGER_PREFIX}${tableName}_${name}`;
    return {
      name: triggerName,
      sql:
        `CREATE TRIGGER ${quoteIdentifier(triggerName)} AFTER ${event} ON ${on} ` +
        `WHEN ${condition} BEGIN ${body} END`,
    };
  }

  const isSameKey = `OLD.${keyColumn} IS NEW.${keyColumn}`;
  const isChanged = columns
    .map(({ name }) => `OLD.${quoteIdentifier(name)} IS NOT NEW.${quoteIdentifier(name)}`)
    .join(" OR ");
  return [
    trigger("insert", "INSERT", isAppWrite("NEW"), logEvent("insert", "NEW")),
    trigger(
      "update",
      "UPDATE",
      `${isSameKey} AND (${isChanged}) AND ${isAppWrite("NEW")}`,
      logEvent("update", "NEW"),
    ),
    // A row under another key is another row.
    trigger(
      "rekey",
      "UPDATE",
      `NOT (${isSameKey}) AND ${isAppWrite("NEW")}`,
      `${logEvent("delete", "OLD")} ${logEvent("insert", "NEW")}`,
    ),
    trigger("delete", "DELETE", isAppWrite("OLD"), logEvent("delete", "OLD")),
  ];
}

export type StoredSchema = { fingerprint: string; migration_version: string | null };

/** `null` for a file the event log has never opened. */
export async function readStoredSchema(database: SqlExecutor): Promise<StoredSchema | null> {
  const [table] = await database.execute(
    `SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'es_schema'`,
  );
  if (!table) return null;
  const [stored] = await database.execute<StoredSchema>(`SELECT * FROM es_schema WHERE id = 1`);
  if (!stored) return null;
  const layoutVersion = (JSON.parse(stored.fingerprint) as [number])[0];
  if (layoutVersion !== LAYOUT_VERSION) throw new OldDatabaseError();
  return stored;
}

async function readTriggers(database: SqlExecutor): Promise<Trigger[]> {
  return database.execute<Trigger>(
    `SELECT name, sql FROM sqlite_master WHERE type = 'trigger' AND substr(name, 1, ?) = ?`,
    [TRIGGER_PREFIX.length, TRIGGER_PREFIX],
  );
}

function* dropTriggers(triggers: ReadonlyArray<Trigger>): Steps<void> {
  for (const { name } of triggers) yield* run(`DROP TRIGGER ${quoteIdentifier(name)}`);
}

/** Runs migrations while the triggers are gone. `planSchema` puts them back. */
export async function runWithoutTriggers(
  database: EventLogDatabase,
  migrate: () => unknown,
): Promise<void> {
  const triggers = await readTriggers(database);
  if (triggers.length > 0) await database.transaction(() => dropTriggers(triggers));
  try {
    await migrate();
  } catch (error) {
    // The app may carry on with its old tables, and its edits must not get lost.
    for (const { sql } of triggers) {
      await database
        .transaction(() => run(sql))
        .catch(() => {
          // The migration got far enough to change this table.
        });
    }
    throw error;
  }
}

export type SchemaPlan = {
  /** Nothing to write: tables and triggers are as this version of the app wants them. */
  isCurrent: boolean;
  install: (clientId: string, migrationVersion: string | null) => Steps<void>;
};

export async function planSchema(
  database: SqlExecutor,
  tables: ReadonlyArray<SyncedTable>,
  format: LogFormat,
  stored: StoredSchema | null,
): Promise<SchemaPlan> {
  const triggers = tables.flatMap((table) => triggersFor(table, format));
  const fingerprint = JSON.stringify([
    LAYOUT_VERSION,
    format.eventSchemaVersion,
    triggers.map((trigger) => trigger.sql),
  ]);
  const installed = await readTriggers(database);
  // A migration that rebuilds a table removes its triggers without a word.
  const installedSql = new Set(installed.map((trigger) => trigger.sql));
  const areTriggersCurrent =
    installed.length === triggers.length && triggers.every(({ sql }) => installedSql.has(sql));

  return {
    isCurrent: stored?.fingerprint === fingerprint && areTriggersCurrent,
    *install(clientId, migrationVersion) {
      for (const statement of engineTables) yield* run(statement);
      yield* run(`INSERT OR IGNORE INTO es_syncmeta(id, client_id) VALUES (1, ?)`, [clientId]);
      yield* dropTriggers(installed);
      for (const trigger of triggers) yield* run(trigger.sql);
      yield* run(
        `INSERT INTO es_schema(id, fingerprint, migration_version) VALUES (1, ?, ?)
         ON CONFLICT(id) DO UPDATE SET fingerprint = excluded.fingerprint,
           migration_version = excluded.migration_version`,
        [fingerprint, migrationVersion],
      );
    },
  };
}

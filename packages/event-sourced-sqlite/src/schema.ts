import type { SqlExecutor } from "./driver";
import type { CollectionDefinition, IndexDefinition } from "./types";

/**
 * - `es_rows_<collection>`: one row per key. `data` is the JSON row, or NULL
 *   once deleted. `version` is the event that wrote it, `global_seq` the newest
 *   server event the row already contains. A local write keeps it.
 * - `es_outbox`: every local event. `is_synced = 0` until the server confirms.
 *   `maybe_sent = 1` when the server may have it although no answer arrived.
 * - `es_inbox`: pulled events that cannot be applied yet. Normally empty.
 * - `es_deadletter`: events that will not make progress by themselves.
 * - `es_syncmeta`: one row with identity, cursor and the local sequence.
 *
 * `local_seq` is the outbox primary key and comes from a stored counter, so it
 * cannot go backwards after pruning or a clock change.
 */
const engineTables = [
  `CREATE TABLE IF NOT EXISTS es_outbox (
    local_seq INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    collection_id TEXT NOT NULL,
    type TEXT NOT NULL,
    key NOT NULL,
    payload TEXT NOT NULL,
    previous TEXT,
    tx_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    base_version TEXT,
    timestamp INTEGER NOT NULL,
    global_seq INTEGER,
    is_synced INTEGER NOT NULL DEFAULT 0,
    maybe_sent INTEGER NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER,
    last_error TEXT,
    compacted_at INTEGER
  )`,
  `CREATE INDEX IF NOT EXISTS es_outbox_pending ON es_outbox(local_seq) WHERE is_synced = 0`,
  `CREATE INDEX IF NOT EXISTS es_outbox_pending_row
    ON es_outbox(collection_id, key, local_seq) WHERE is_synced = 0`,
  `CREATE TABLE IF NOT EXISTS es_inbox (
    global_seq INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL,
    collection_id TEXT NOT NULL,
    key NOT NULL,
    reason TEXT NOT NULL,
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
  `CREATE TABLE IF NOT EXISTS es_syncmeta (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    client_id TEXT NOT NULL,
    backend_id TEXT,
    pull_cursor INTEGER NOT NULL DEFAULT 0,
    next_local_seq INTEGER NOT NULL DEFAULT 1,
    last_sync_at INTEGER
  )`,
];

export function quoteIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

export function rowTable(collectionId: string): string {
  return quoteIdentifier(`es_rows_${collectionId}`);
}

/** The JSON path of a field, as a SQL string literal: `'$."externalIds"."catalog"'`. */
export function jsonPathLiteral(path: ReadonlyArray<string>): string | null {
  // SQLite has no escape for a quote inside a quoted path segment.
  if (path.length === 0 || path.some((segment) => /["\\\0]/.test(segment))) return null;
  // Plain names stay unquoted, so hand-written `'$.createdAt'` matches the index too.
  const segments = path.map((segment) => {
    if (/^[A-Za-z_][A-Za-z0-9_]*$/.test(segment)) return `.${segment}`;
    return `."${segment}"`;
  });
  const jsonPath = `$${segments.join("")}`;
  return `'${jsonPath.replaceAll("'", "''")}'`;
}

export function fieldExpression(path: ReadonlyArray<string>): string | null {
  const literal = jsonPathLiteral(path);
  return literal === null ? null : `json_extract(data, ${literal})`;
}

function indexFields(definition: IndexDefinition): ReadonlyArray<string> {
  return typeof definition === "string" ? [definition] : definition;
}

function indexStatement(collectionId: string, definition: IndexDefinition): [string, string] {
  const fields = indexFields(definition);
  const expressions = fields.map((field) => {
    const expression = fieldExpression(field.split("."));
    if (expression === null) throw new Error(`Cannot index the field ${JSON.stringify(field)}.`);
    return expression;
  });
  const name = `es_rows_${collectionId}__${fields.join("__")}`;
  const sql =
    `CREATE INDEX IF NOT EXISTS ${quoteIdentifier(name)} ON ${rowTable(collectionId)}` +
    `(${expressions.join(", ")}) WHERE data IS NOT NULL`;
  return [name, sql];
}

/** Bump when a table or view above changes shape. */
const LAYOUT_VERSION = 1;

type Schema = { statements: string[]; indexNames: Set<string>; fingerprint: string };

/** Everything these collections need. The fingerprint changes when the app does. */
export function describeSchema(
  collections: Readonly<Record<string, CollectionDefinition<any>>>,
  eventSchemaVersion: number,
): Schema {
  const statements = [...engineTables];
  const indexNames = new Set<string>();
  const localOnlyIds: string[] = [];
  for (const [collectionId, definition] of Object.entries(collections)) {
    if (definition.localOnly) localOnlyIds.push(collectionId);
    const table = rowTable(collectionId);
    statements.push(
      `CREATE TABLE IF NOT EXISTS ${table} (
        key PRIMARY KEY NOT NULL,
        data TEXT,
        version TEXT,
        global_seq INTEGER
      )`,
      // The table for hand-written SQL: live rows only, under the collection's own name.
      `CREATE VIEW IF NOT EXISTS ${quoteIdentifier(collectionId)} AS
        SELECT key, data FROM ${table} WHERE data IS NOT NULL`,
    );
    for (const index of definition.indexes ?? []) {
      const [name, sql] = indexStatement(collectionId, index);
      indexNames.add(name);
      statements.push(sql);
    }
  }
  const fingerprint = JSON.stringify([
    LAYOUT_VERSION,
    eventSchemaVersion,
    localOnlyIds,
    statements,
  ]);
  return { statements, indexNames, fingerprint };
}

export async function isSchemaCurrent(executor: SqlExecutor, schema: Schema): Promise<boolean> {
  try {
    const [stored] = await executor.execute<{ fingerprint: string }>(
      `SELECT fingerprint FROM es_schema WHERE id = 1`,
    );
    return stored?.fingerprint === schema.fingerprint;
  } catch (error) {
    // The first open of a new file.
    if (error instanceof Error && error.message.includes("no such table")) return false;
    throw error;
  }
}

/** Creates what is missing and drops indexes that are no longer declared. */
export async function createSchema(
  tx: SqlExecutor,
  collections: Readonly<Record<string, CollectionDefinition<any>>>,
  schema: Schema,
): Promise<void> {
  await tx.execute(
    `CREATE TABLE IF NOT EXISTS es_schema (id INTEGER PRIMARY KEY CHECK (id = 1), fingerprint TEXT)`,
  );
  for (const statement of schema.statements) await tx.execute(statement);
  const existing = await tx.execute<{ name: string }>(
    `SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'es\\_rows\\_%\\_\\_%' ESCAPE '\\'`,
  );
  for (const { name } of existing) {
    const isOurs = Object.keys(collections).some((id) => name.startsWith(`es_rows_${id}__`));
    if (isOurs && !schema.indexNames.has(name)) {
      await tx.execute(`DROP INDEX ${quoteIdentifier(name)}`);
    }
  }
  await tx.execute(
    `INSERT INTO es_schema(id, fingerprint) VALUES (1, ?)
     ON CONFLICT(id) DO UPDATE SET fingerprint = excluded.fingerprint`,
    [schema.fingerprint],
  );
}

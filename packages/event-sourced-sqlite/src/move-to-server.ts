import { run, type Steps } from "./database";
import { nowInMilliseconds, quoteIdentifier, quoteText } from "./sql-text";
import { rowAsJsonSql, type SyncedTable } from "./tables";

/**
 * Points this device at another server. No row of the app is changed.
 *
 * Rows this device ever edited are queued as they are now. Queuing the whole
 * history could put an old version after a newer one the server already has.
 * `needs_upload` makes the next complete pull queue the other rows, but only
 * those the new server turned out not to have.
 */
export function* moveToServer(
  tables: ReadonlyArray<SyncedTable>,
  options: { backendId: string; clientId: string; eventSchemaVersion: number },
): Steps<void> {
  yield* run(`DROP TABLE IF EXISTS temp.es_history`);
  yield* run(
    `CREATE TEMP TABLE es_history AS
     SELECT collection_id, key, MIN(local_seq) AS first_seq, MAX(local_seq) AS last_seq
     FROM es_outbox GROUP BY collection_id, key`,
  );
  const [newest] = yield* run<{ local_seq: number | null }>(
    `SELECT MAX(local_seq) AS local_seq FROM es_outbox`,
  );

  // Deleted rows, and rows of collections this version of the app does not have.
  const requeued = [
    `SELECT h.first_seq, o.collection_id,
       CASE o.type WHEN 'delete' THEN 'delete' ELSE 'insert' END, o.key, o.payload
     FROM temp.es_history h JOIN es_outbox o ON o.local_seq = h.last_seq
     WHERE o.type = 'delete' OR NOT (${isOneOf("o.collection_id", tables)})`,
  ];
  for (const table of tables) {
    const key = `r.${quoteIdentifier(table.key)}`;
    requeued.push(
      `SELECT h.first_seq, h.collection_id, 'insert', ${key}, ${rowAsJsonSql(table, "r")}
       FROM temp.es_history h JOIN ${quoteIdentifier(table.table)} r ON ${key} = h.key
       WHERE h.collection_id = ${quoteText(table.collectionId)}
         AND NOT EXISTS (SELECT 1 FROM es_outbox o
           WHERE o.local_seq = h.last_seq AND o.type = 'delete')`,
    );
  }
  // The order in which the rows were first written: parents before their children.
  yield* run(
    `INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
     SELECT column2, column3, column4, column5, ?, ${nowInMilliseconds} FROM (
       SELECT NULL AS column1, NULL AS column2, NULL AS column3, NULL AS column4, NULL AS column5
       WHERE false UNION ALL ${requeued.join(" UNION ALL ")}
     ) ORDER BY column1`,
    [options.eventSchemaVersion],
  );
  yield* run(`DELETE FROM es_outbox WHERE local_seq <= ?`, [newest?.local_seq ?? 0]);
  yield* run(`DROP TABLE temp.es_history`);
  yield* run(`DELETE FROM es_inbox`);
  yield* run(`DELETE FROM es_rowversions`);
  yield* run(
    `UPDATE es_syncmeta SET client_id = ?, backend_id = ?, pull_cursor = 0, needs_upload = 1
     WHERE id = 1`,
    [options.clientId, options.backendId],
  );
}

function isOneOf(column: string, tables: ReadonlyArray<SyncedTable>): string {
  const ids = tables.map((table) => quoteText(table.collectionId));
  return `${column} IN (${ids.join(", ")})`;
}

package io.github.tigawanna.eventlog

/**
 * Points this device at another server. No row of the app is changed.
 *
 * Rows this device ever edited are queued as they are now. Queuing the whole history could put an
 * old version after a newer one the server already has. `needs_upload` makes the next complete pull
 * queue the other rows, but only those the new server turned out not to have.
 */
internal suspend fun SqlExecutor.moveToServer(
    tables: Collection<SyncedTable>,
    backendId: String,
    eventSchemaVersion: Int,
) {
    execute("DROP TABLE IF EXISTS temp.es_history")
    execute(
        """CREATE TEMP TABLE es_history AS
           SELECT collection_id, key, MIN(local_seq) AS first_seq, MAX(local_seq) AS last_seq
           FROM es_outbox GROUP BY collection_id, key""",
    )
    val newestSeq = execute("SELECT MAX(local_seq) AS local_seq FROM es_outbox")[0].longOrNull("local_seq") ?: 0

    val knownCollections = tables.joinToString(", ") { quoteText(it.collectionId) }
    // Deleted rows, and rows of collections this version of the app does not have.
    val requeued = mutableListOf(
        """SELECT h.first_seq, o.collection_id,
             CASE o.type WHEN 'delete' THEN 'delete' ELSE 'insert' END, o.key, o.payload
           FROM temp.es_history h JOIN es_outbox o ON o.local_seq = h.last_seq
           WHERE o.type = 'delete' OR NOT (o.collection_id IN ($knownCollections))""",
    )
    for (table in tables) {
        val key = "r.${quoteIdentifier(table.key)}"
        requeued += """SELECT h.first_seq, h.collection_id, 'insert', $key, ${table.rowAsJsonSql("r")}
           FROM temp.es_history h JOIN ${quoteIdentifier(table.table)} r ON $key = h.key
           WHERE h.collection_id = ${quoteText(table.collectionId)}
             AND NOT EXISTS (SELECT 1 FROM es_outbox o
               WHERE o.local_seq = h.last_seq AND o.type = 'delete')"""
    }
    // The order in which the rows were first written: parents before their children.
    execute(
        """INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
           SELECT column2, column3, column4, column5, ?, $NOW_IN_MILLISECONDS FROM (
             SELECT NULL AS column1, NULL AS column2, NULL AS column3, NULL AS column4, NULL AS column5
             WHERE false UNION ALL ${requeued.joinToString(" UNION ALL ")}
           ) ORDER BY column1""",
        eventSchemaVersion,
    )
    execute("DELETE FROM es_outbox WHERE local_seq <= ?", newestSeq)
    execute("DROP TABLE temp.es_history")
    execute("DELETE FROM es_inbox")
    execute("DELETE FROM es_rowversions")
    execute(
        """UPDATE es_syncmeta SET client_id = ?, backend_id = ?, pull_cursor = 0, needs_upload = 1
           WHERE id = 1""",
        createId(),
        backendId,
    )
}

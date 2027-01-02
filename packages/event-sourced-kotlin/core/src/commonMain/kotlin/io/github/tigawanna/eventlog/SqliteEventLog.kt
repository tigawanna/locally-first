package io.github.tigawanna.eventlog

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.job
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlin.time.Duration

private class SyncMeta(
    val clientId: String,
    val backendId: String?,
    val pullCursor: Long,
    val lastSyncAt: Long?,
    val needsUpload: Boolean,
)

internal class SqliteEventLog(
    private val database: EventLogDatabase,
    private val tables: Map<String, SyncedTable>,
    private val transport: SyncTransport?,
    private val config: EventLogConfig,
) : EventLog {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val applyContext =
        ApplyContext(database, tables, config.eventSchemaVersion, config.upcast, config.now)

    // Without a limit, because a slow collector must not hold up a sync or miss a row.
    private val mutableChanges = MutableSharedFlow<CommittedChanges>(extraBufferCapacity = Int.MAX_VALUE)
    override val changes: Flow<CommittedChanges> = mutableChanges.asSharedFlow()

    // Asking who it is before every push is pointless for a server that never says.
    private var serverNamesItself = true

    suspend fun start() {
        heard = readNewest()
        retryHeldBack(
            listOf(HeldBackReason.UnknownCollection, HeldBackReason.NewerSchema, HeldBackReason.Constraint),
        )
    }

    // region Changes

    private data class Newest(val localSeq: Long, val pullCursor: Long)

    /** What collectors of [changes] have heard of. */
    private var heard = Newest(0, 0)
    private val heardMutex = Mutex()

    private suspend fun readNewest(): Newest {
        val newest = database.execute(
            """SELECT pull_cursor, IFNULL((SELECT seq FROM sqlite_sequence WHERE name = 'es_outbox'), 0)
                 AS local_seq FROM es_syncmeta WHERE id = 1""",
        )[0]
        return Newest(newest.long("local_seq"), newest.long("pull_cursor"))
    }

    private fun announce(origin: CommittedChanges.Origin, collections: Map<String, List<RowKey>>) {
        if (collections.isNotEmpty()) mutableChanges.tryEmit(CommittedChanges(origin, collections))
    }

    private suspend fun announceNewRows(origin: CommittedChanges.Origin, sql: String, after: Long) {
        val rows = database.execute(sql, after)
        announce(origin, rows.groupBy({ it.text("collection_id") }, { RowKey.fromSql(it["key"]) }))
    }

    override suspend fun announceWrites(): Unit = heardMutex.withLock {
        val newest = readNewest()
        val before = heard
        heard = newest
        if (mutableChanges.subscriptionCount.value == 0) return
        if (newest.localSeq > before.localSeq) {
            announceNewRows(
                CommittedChanges.Origin.Local,
                "SELECT DISTINCT collection_id, key FROM es_outbox WHERE local_seq > ?",
                before.localSeq,
            )
        }
        if (newest.pullCursor > before.pullCursor) {
            announceNewRows(
                CommittedChanges.Origin.Remote,
                "SELECT collection_id, key FROM es_rowversions WHERE global_seq > ?",
                before.pullCursor,
            )
        }
    }

    private fun announceApplied(applied: ApplyResult) {
        announce(CommittedChanges.Origin.Remote, applied.rows)
    }

    // endregion

    // region One sync at a time

    /** A sync that several callers wait for. */
    private class SharedSync {
        lateinit var result: Deferred<SyncResult>
        var callerCount = 0
    }

    private val syncMutex = Mutex()
    private var runningSync: SharedSync? = null

    /** Starts when the running one ends, because that one may already be past the newest edits. */
    private var waitingSync: SharedSync? = null

    override suspend fun sync(wait: Duration): SyncResult {
        checkNotNull(transport) { "This event log was opened without a sync transport." }
        val shared = syncMutex.withLock { joinOrStart(wait).also { it.callerCount += 1 } }
        try {
            return shared.result.await()
        } catch (error: CancellationException) {
            currentCoroutineContext().ensureActive()
            throw EventLogClosedException()
        } finally {
            withContext(NonCancellable) {
                syncMutex.withLock {
                    shared.callerCount -= 1
                    if (shared.callerCount == 0) shared.result.cancel()
                }
            }
        }
    }

    private fun joinOrStart(wait: Duration): SharedSync {
        val waiting = waitingSync
        if (waiting != null && waiting.result.isActive) return waiting
        val running = runningSync
        if (running == null || running.result.isCompleted) {
            return launchSync(after = null, wait).also {
                runningSync = it
                waitingSync = null
            }
        }
        if (wait == Duration.ZERO && running.result.isActive) return running
        return launchSync(after = running, wait).also { waitingSync = it }
    }

    private fun launchSync(after: SharedSync?, wait: Duration): SharedSync {
        val shared = SharedSync()
        shared.result = scope.async {
            if (after != null) {
                after.result.join()
                syncMutex.withLock {
                    runningSync = shared
                    if (waitingSync === shared) waitingSync = null
                }
            }
            runSync(wait)
        }
        return shared
    }

    // endregion

    // region Sync

    private suspend fun readMeta(): SyncMeta {
        val meta = database.execute("SELECT * FROM es_syncmeta WHERE id = 1")[0]
        return SyncMeta(
            clientId = meta.text("client_id"),
            backendId = meta.textOrNull("backend_id"),
            pullCursor = meta.long("pull_cursor"),
            lastSyncAt = meta.longOrNull("last_sync_at"),
            needsUpload = meta.long("needs_upload") == 1L,
        )
    }

    /** A request that gives up by itself must not look as if the app cancelled the sync. */
    private suspend fun <T> callServer(request: suspend SyncTransport.() -> T): T {
        try {
            return transport!!.request()
        } catch (error: CancellationException) {
            currentCoroutineContext().ensureActive()
            throw SyncTimeoutException(error)
        }
    }

    private suspend fun pullPage(since: Long): PullResponse {
        val answer = callServer { pull(since) }
        serverNamesItself = answer.backendId != null
        requireSameBackend(answer.backendId)
        return answer
    }

    private suspend fun pushBatch(events: List<OutboundEvent>): PushResponse {
        val answer = callServer { push(events) }
        if (answer.backendId != null) requireSameBackend(answer.backendId)
        return answer
    }

    /** Gives held back events another chance. Returns how many rows they changed. */
    private suspend fun retryHeldBack(
        reasons: List<HeldBackReason>,
        before: suspend SqlExecutor.() -> Unit = {},
    ): Int {
        val waiting = database.execute("SELECT DISTINCT reason FROM es_inbox").map { it.text("reason") }
        var applied = 0
        for (reason in reasons) {
            if (reason.sqlName !in waiting) continue
            val retry = HeldBackRetry.WithReason(reason)
            val result = applyServerEvents(applyContext, events = emptyList(), retry, before)
            applied += result.rowCount
            announceApplied(result)
        }
        return applied
    }

    /** Under [BackendMismatchPolicy.Fail], throws unless this is the server the device belongs to. */
    private suspend fun requireSameBackend(received: String?) {
        if (config.onBackendMismatch != BackendMismatchPolicy.Fail) return
        val expected = readMeta().backendId
        if (expected == null) {
            if (received == null) return
            database.transaction { execute("UPDATE es_syncmeta SET backend_id = ? WHERE id = 1", received) }
            return
        }
        if (expected != received) throw BackendMismatchException(expected, received)
    }

    private suspend fun switchBackend(lock: SyncLock, backendId: String) {
        database.transaction {
            lock.assertHeld(this)
            moveToServer(tables.values, backendId, config.eventSchemaVersion)
        }
    }

    private fun mustSwitchBackend(known: String?, received: String?): Boolean =
        config.onBackendMismatch == BackendMismatchPolicy.ResetCursor &&
            known != null && received != null && known != received

    /** Asks the server who it is before any event leaves this device. */
    private suspend fun verifyBackendBeforePush(lock: SyncLock) {
        if (config.onBackendMismatch == BackendMismatchPolicy.Ignore) return
        val queued = database.execute("SELECT 1 FROM es_outbox WHERE is_synced = 0 LIMIT 1")
        if (queued.isEmpty()) return
        val meta = readMeta()
        if (meta.backendId == null && !serverNamesItself) return
        val answer = pullPage(meta.pullCursor)
        if (mustSwitchBackend(meta.backendId, answer.backendId)) switchBackend(lock, answer.backendId!!)
    }

    private class PullOutcome(val result: SyncResult, val wasMoved: Boolean)

    private suspend fun pullPages(lock: SyncLock): PullOutcome {
        var outcome = SyncResult()
        val meta = readMeta()
        var knownBackendId = meta.backendId
        var since = maxOf(0, meta.pullCursor - config.pullOverlap)
        repeat(config.maxPullPages) {
            val answer = pullPage(since)
            if (mustSwitchBackend(knownBackendId, answer.backendId)) {
                switchBackend(lock, answer.backendId!!)
                return PullOutcome(outcome, wasMoved = true)
            }
            if (config.onBackendMismatch != BackendMismatchPolicy.Fail) {
                knownBackendId = knownBackendId ?: answer.backendId
            }

            val events = answer.events.sortedBy { it.globalSeq }
            val nextCursor = maxOf(
                since,
                events.lastOrNull()?.globalSeq ?: 0,
                answer.cursor.toLongOrNull() ?: 0,
            )
            val commits = splitIntoCommits(events).ifEmpty { listOf(emptyList()) }
            commits.forEachIndexed { index, commitEvents ->
                val isLast = index == commits.lastIndex
                val cursor = if (isLast) nextCursor else commitEvents.last().globalSeq
                val applied = applyServerEvents(
                    applyContext,
                    commitEvents,
                    HeldBackRetry.SameRows,
                    before = { lock.assertHeld(this) },
                    after = {
                        execute(
                            """UPDATE es_syncmeta SET pull_cursor = MAX(pull_cursor, ?), last_sync_at = ?,
                                 backend_id = COALESCE(backend_id, ?) WHERE id = 1""",
                            cursor,
                            config.now(),
                            knownBackendId,
                        )
                    },
                )
                outcome = outcome.copy(
                    applied = outcome.applied + applied.rowCount,
                    heldBack = outcome.heldBack + applied.heldBack,
                    deadLettered = outcome.deadLettered + applied.deadLettered,
                )
                announceApplied(applied)
            }
            outcome = outcome.copy(pulled = outcome.pulled + events.size)
            // A server that says "more" without moving would keep this loop going forever.
            if (!answer.hasMore || nextCursor <= since) {
                val late = retryHeldBack(listOf(HeldBackReason.PendingLocal, HeldBackReason.Constraint)) {
                    lock.assertHeld(this)
                }
                return PullOutcome(outcome.copy(applied = outcome.applied + late), wasMoved = false)
            }
            since = nextCursor
        }
        throw PullPageLimitException(config.maxPullPages)
    }

    /** Whether edits are waiting that were never sent, such as children deleted with their parent. */
    private suspend fun hasUnsentEvents(): Boolean =
        database.execute("SELECT 1 FROM es_outbox WHERE is_synced = 0 AND event_id IS NULL LIMIT 1").isNotEmpty()

    private suspend fun push(lock: SyncLock): PushOutcome {
        if (config.foldPendingUpdates) database.transaction { foldUnsentEvents(config.sendPrevious) }
        return pushPending(
            PushContext(
                apply = applyContext,
                clientId = readMeta().clientId,
                send = ::pushBatch,
                config = config,
                assertLock = { lock.assertHeld(this) },
                onApplied = ::announceApplied,
            ),
        )
    }

    private suspend fun uploadRowsWithoutEvents(lock: SyncLock) {
        database.transaction {
            lock.assertHeld(this)
            for (table in tables.values) logRowsWithoutEvents(table, config.eventSchemaVersion)
            execute("UPDATE es_syncmeta SET needs_upload = 0 WHERE id = 1")
        }
    }

    private suspend fun runSync(wait: Duration): SyncResult =
        database.withSyncLock(config.syncLockExpiresAfter, wait) { lock ->
            announceWrites()
            var total = SyncResult()
            // A pull can leave something to send, so there may be a second round.
            for (round in 1..3) {
                verifyBackendBeforePush(lock)
                val pushed = push(lock)
                if (pushed.error is BackendMismatchException) throw pushed.error
                val pulled = pullPages(lock)
                total = SyncResult(
                    pushed = total.pushed + pushed.pushed,
                    pulled = total.pulled + pulled.result.pulled,
                    applied = total.applied + pulled.result.applied,
                    heldBack = total.heldBack + pulled.result.heldBack,
                    deadLettered = total.deadLettered + pushed.deadLettered + pulled.result.deadLettered,
                    pushError = pushed.error,
                )
                if (pulled.wasMoved) continue
                if (readMeta().needsUpload) uploadRowsWithoutEvents(lock)
                if (pushed.error != null || !hasUnsentEvents()) break
            }
            // Everything this sync pulled has been announced already.
            heardMutex.withLock { heard = heard.copy(pullCursor = readNewest().pullCursor) }
            total
        }

    // endregion

    override suspend fun <T> transaction(work: suspend SqlExecutor.() -> T): T {
        val result = database.transaction {
            val outerId = execute("SELECT tx_id FROM es_transaction WHERE id = 1")[0].textOrNull("tx_id")
            // Inside another `transaction`, everything belongs to that one.
            if (outerId != null) return@transaction work()
            execute("UPDATE es_transaction SET tx_id = ? WHERE id = 1", createId())
            val value = work()
            execute("UPDATE es_transaction SET tx_id = NULL WHERE id = 1")
            value
        }
        announceWrites()
        return result
    }

    private fun requireTable(collectionId: String): SyncedTable =
        requireNotNull(tables[collectionId]) { "\"$collectionId\" is not a declared table." }

    override suspend fun logExistingRows(collectionId: String): Int {
        val table = requireTable(collectionId)
        return database.transaction { logRowsWithoutEvents(table, config.eventSchemaVersion) }
    }

    override suspend fun pendingEvents(): List<PendingEvent> = database.readPendingEvents()

    override suspend fun heldBackEvents(): List<HeldBackEvent> =
        database.execute("SELECT reason, message, event FROM es_inbox ORDER BY global_seq").map { row ->
            HeldBackEvent(
                reason = HeldBackReason.entries.first { it.sqlName == row.text("reason") },
                message = row.textOrNull("message"),
                event = SyncJson.decodeFromString(ServerEvent.serializer(), row.text("event")),
            )
        }

    // region Dead letters

    override suspend fun deadLetters(): List<DeadLetter> =
        database.execute("SELECT * FROM es_deadletter ORDER BY failed_at, event_id").map(::readDeadLetter)

    private fun readDeadLetter(row: SqlRow): DeadLetter {
        val letter = DeadLetter(
            eventId = row.text("event_id"),
            direction = DeadLetterDirection.entries.first { it.sqlName == row.text("direction") },
            reason = DeadLetterReason.entries.first { it.sqlName == row.text("reason") },
            message = row.text("message"),
            code = row.textOrNull("code"),
            failedAt = row.long("failed_at"),
            attemptCount = row.long("attempt_count").toInt(),
            collectionId = "",
            type = MutationType.Delete,
            key = RowKey(""),
            payload = EMPTY_PAYLOAD,
            previous = null,
            baseVersion = null,
            timestamp = 0,
            globalSeq = null,
        )
        if (letter.direction == DeadLetterDirection.Inbound) {
            val event = SyncJson.decodeFromString(ServerEvent.serializer(), row.text("event"))
            return letter.copy(
                collectionId = event.collectionId,
                type = event.type,
                key = event.key,
                payload = event.payload,
                previous = event.previous,
                timestamp = event.timestamp,
                globalSeq = event.globalSeq,
            )
        }
        val event = SyncJson.decodeFromString(PendingEvent.serializer(), row.text("event"))
        return letter.copy(
            collectionId = event.collectionId,
            type = event.type,
            key = event.key,
            payload = event.payload,
            previous = event.previous,
            baseVersion = event.baseVersion,
            timestamp = event.timestamp,
        )
    }

    override suspend fun retryDeadLetter(eventId: String) {
        val row = database.execute("SELECT * FROM es_deadletter WHERE event_id = ?", eventId).firstOrNull()
        requireNotNull(row) { "No dead letter with event id \"$eventId\"." }
        val letter = readDeadLetter(row)
        if (letter.direction == DeadLetterDirection.Inbound) {
            val event = SyncJson.decodeFromString(ServerEvent.serializer(), row.text("event"))
            val applied = applyServerEvents(applyContext, listOf(event), before = { deleteDeadLetter(eventId) })
            announceApplied(applied)
            return
        }
        val table = requireTable(letter.collectionId)
        val key = table.storedKey(letter.key)
        database.transaction {
            deleteDeadLetter(eventId)
            writeAsNewestEdit(table, key, letter)
        }
        announce(CommittedChanges.Origin.Local, mapOf(table.collectionId to listOf(key)))
    }

    private suspend fun SqlExecutor.writeAsNewestEdit(table: SyncedTable, key: RowKey, letter: DeadLetter) {
        val collectionId = quoteText(table.collectionId)
        val source = "${quoteIdentifier(table.table)} r WHERE r.${quoteIdentifier(table.key)} = ?"
        val isStored = execute("SELECT 1 FROM $source", key).isNotEmpty()
        val isDelete = letter.type == MutationType.Delete
        // The row usually still shows this edit, so writing it would not log anything.
        whileApplying(listOf(table to key)) {
            if (isDelete) deleteRows(table, listOf(key)) else upsertRows(table, listOf(key to letter.payload))
        }
        // No id yet: the server may remember its answer to the old one.
        if (isDelete) {
            execute(
                """INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
                   VALUES ($collectionId, 'delete', ?, ?, ?, $NOW_IN_MILLISECONDS)""",
                key,
                letter.payload.toString(),
                config.eventSchemaVersion,
            )
            return
        }
        execute(
            """INSERT INTO es_outbox(collection_id, type, key, payload, schema_version, timestamp)
               SELECT $collectionId, ?, ?, ${table.rowAsJsonSql("r")}, ?, $NOW_IN_MILLISECONDS FROM $source""",
            if (isStored) "update" else "insert",
            key,
            config.eventSchemaVersion,
            key,
        )
    }

    private suspend fun SqlExecutor.deleteDeadLetter(eventId: String) {
        execute("DELETE FROM es_deadletter WHERE event_id = ?", eventId)
    }

    override suspend fun discardDeadLetter(eventId: String) {
        database.transaction { deleteDeadLetter(eventId) }
    }

    // endregion

    override suspend fun prune(): PruneResult = database.transaction {
        // The server cannot send anything at or below this again.
        val settledSeq = execute("SELECT pull_cursor FROM es_syncmeta WHERE id = 1")[0].long("pull_cursor") -
            config.pullOverlap
        val removedEvents = execute(
            "DELETE FROM es_outbox WHERE is_synced = 1 AND global_seq <= ? RETURNING 1",
            settledSeq,
        ).size
        // With conflict checks, writing the key again needs the version of its delete.
        if (config.conflictDetection) return@transaction PruneResult(removedEvents, deletedRows = 0)
        val deletedRows = tables.values.sumOf { table ->
            val collectionId = quoteText(table.collectionId)
            execute(
                """DELETE FROM es_rowversions AS v
                   WHERE v.collection_id = $collectionId AND v.global_seq <= ?
                     AND NOT EXISTS (SELECT 1 FROM ${quoteIdentifier(table.table)} r
                       WHERE r.${quoteIdentifier(table.key)} = v.key)
                     AND NOT EXISTS (SELECT 1 FROM es_outbox o INDEXED BY es_outbox_pending
                       WHERE o.collection_id = $collectionId AND o.key = v.key AND o.is_synced = 0)
                     AND NOT EXISTS (SELECT 1 FROM es_inbox i
                       WHERE i.collection_id = $collectionId AND i.key = v.key)
                   RETURNING 1""",
                settledSeq,
            ).size
        }
        PruneResult(removedEvents, deletedRows)
    }

    override suspend fun state(): SyncState {
        val meta = readMeta()
        return SyncState(meta.clientId, meta.backendId, meta.pullCursor, meta.lastSyncAt)
    }

    override suspend fun close() {
        scope.coroutineContext.job.cancelAndJoin()
        database.close()
    }
}

private val EMPTY_PAYLOAD = kotlinx.serialization.json.JsonObject(emptyMap())

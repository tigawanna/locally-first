import Foundation
import GRDB

public typealias JSONRow = [String: JSONValue]

public struct OutboundEvent: Codable, Sendable {
    public var eventId: String
    public var collectionId: String
    public var type: String
    public var key: String
    public var payload: JSONRow
    public var baseVersion: String?
    public var txId: String
    public var clientId: String
    public var schemaVersion = 1
    public var timestamp: Int64
}

public struct PushAnswer: Codable, Sendable {
    public struct Confirmation: Codable, Sendable {
        public var eventId: String
        public var globalSeq: Int64
    }

    public struct Failure: Codable, Sendable {
        public var eventId: String
        public var message: String?
        public var code: String?
        public var retryable: Bool?
    }

    public var confirmed: [Confirmation]?
    public var failed: [Failure]?
}

public struct PullPage: Codable, Sendable {
    public struct Event: Codable, Sendable {
        public var globalSeq: Int64
        public var eventId: String
        public var collectionId: String
        public var type: String
        public var key: String
        public var payload: JSONRow
    }

    public var events: [Event]
    public var hasMore: Bool?
    public var backendId: String?
}

public protocol SyncTransport: Sendable {
    func push(_ events: [OutboundEvent]) async throws -> PushAnswer
    func pull(since: Int64) async throws -> PullPage
}

public struct BackendMismatchError: Error {}

public struct Edit: Sendable {
    public var collection: String
    public var key: String
    /// `nil` deletes the row.
    public var row: JSONRow?

    public init(collection: String, key: String, row: JSONRow?) {
        self.collection = collection
        self.key = key
        self.row = row
    }
}

public actor EventStore {
    private let pool: DatabasePool
    private let transport: any SyncTransport
    private var runningSync: Task<Void, any Error>?

    /// `DatabasePool` turns on WAL itself.
    public init(path: String, transport: any SyncTransport, schemaSQL: String) throws {
        pool = try DatabasePool(path: path)
        self.transport = transport
        try pool.write { db in
            try db.execute(sql: schemaSQL)
            try db.execute(
                sql: "INSERT OR IGNORE INTO sync_meta (id, client_id) VALUES (1, ?)",
                arguments: [newId()]
            )
        }
    }

    // MARK: Reading

    /// The rows now, and again after every commit that changed them.
    public nonisolated func watchAll(_ collection: String) -> AsyncValueObservation<[String: JSONRow]> {
        ValueObservation
            .tracking { db in try readAll(db, collection) }
            .removeDuplicates()
            .values(in: pool)
    }

    public nonisolated func rows(_ collection: String) async throws -> [String: JSONRow] {
        try await pool.read { db in try readAll(db, collection) }
    }

    // MARK: Writing

    public nonisolated func put(_ collection: String, _ key: String, _ row: JSONRow) async throws {
        try await write([Edit(collection: collection, key: key, row: row)])
    }

    public nonisolated func remove(_ collection: String, _ key: String) async throws {
        try await write([Edit(collection: collection, key: key, row: nil)])
    }

    /// All edits commit together and reach the server together.
    public nonisolated func write(_ edits: [Edit]) async throws {
        let txId = newId()
        // GRDB runs this block as one transaction, one writer at a time.
        try await pool.write { db in
            for edit in edits {
                try writeOne(db, edit, txId: txId, canFold: edits.count == 1)
            }
        }
    }

    // MARK: Syncing

    /// Pushes, then pulls. A call during a running sync joins that sync.
    public func sync() async throws {
        if let runningSync {
            return try await runningSync.value
        }
        let task = Task { try await pushThenPull() }
        runningSync = task
        defer { runningSync = nil }
        try await task.value
    }

    private func pushThenPull() async throws {
        if try await pool.read({ db in try nextBatch(db) }).isEmpty == false {
            let answer = try await transport.pull(since: pullCursor())
            try await requireKnownBackend(answer.backendId)
        }
        while try await pushBatch() {}
        while try await pullPage() {}
    }

    private func pullCursor() async throws -> Int64 {
        try await pool.read { db in
            try Int64.fetchOne(db, sql: "SELECT pull_cursor FROM sync_meta") ?? 0
        }
    }

    private func requireKnownBackend(_ received: String?) async throws {
        try await pool.write { db in
            let known = try String.fetchOne(db, sql: "SELECT backend_id FROM sync_meta")
            if let known, known != received { throw BackendMismatchError() }
            if known == nil, let received {
                try db.execute(sql: "UPDATE sync_meta SET backend_id = ?", arguments: [received])
            }
        }
    }

    private func pushBatch() async throws -> Bool {
        let batch = try await pool.write { db in
            let events = try nextBatch(db)
            // Written before sending. From here on the server may have these events.
            for event in events {
                try db.execute(
                    sql: "UPDATE outbox SET last_attempt_at = ? WHERE event_id = ?",
                    arguments: [now(), event.eventId]
                )
            }
            return events
        }
        if batch.isEmpty { return false }

        let answer = try await transport.push(batch)
        let confirmed = answer.confirmed ?? []
        let failed = answer.failed ?? []
        try await pool.write { db in
            let sent = Dictionary(uniqueKeysWithValues: batch.map { ($0.eventId, $0) })
            for confirmation in confirmed {
                guard let event = sent[confirmation.eventId] else { continue }
                try confirm(db, event, globalSeq: confirmation.globalSeq)
            }
            for event in batch {
                let failure = failed.first { $0.eventId == event.eventId }
                guard let failure, failure.retryable != true else { continue }
                try park(db, event, failure)
            }
        }
        let gotNoAnswer = confirmed.isEmpty && failed.isEmpty
        return !gotNoAnswer && !failed.contains { $0.retryable == true }
    }

    private func pullPage() async throws -> Bool {
        let page = try await transport.pull(since: pullCursor())
        try await requireKnownBackend(page.backendId)
        let events = page.events.sorted { $0.globalSeq < $1.globalSeq }
        guard let last = events.last else { return false }
        try await pool.write { db in
            for event in events {
                try applyPulled(db, event)
            }
            // Rows and cursor commit together, so a crash repeats the page or skips it.
            try db.execute(sql: "UPDATE sync_meta SET pull_cursor = ?", arguments: [last.globalSeq])
        }
        return page.hasMore == true
    }
}

// MARK: - Steps inside a transaction

private struct Head {
    var version: String
    var globalSeq: Int64?
    var appliedGlobalSeq: Int64
}

private func newId() -> String { UUID().uuidString.lowercased() }

private func now() -> Int64 { Int64(Date().timeIntervalSince1970 * 1000) }

private func encode(_ row: JSONRow) throws -> String {
    String(decoding: try JSONEncoder().encode(row), as: UTF8.self)
}

private func decode(_ json: String) throws -> JSONRow {
    try JSONDecoder().decode(JSONRow.self, from: Data(json.utf8))
}

private func readAll(_ db: Database, _ collection: String) throws -> [String: JSONRow] {
    let rows = try Row.fetchAll(
        db, sql: "SELECT key, data FROM rows WHERE collection_id = ?", arguments: [collection]
    )
    return try Dictionary(uniqueKeysWithValues: rows.map { row in
        (row["key"] as String, try decode(row["data"]))
    })
}

private func writeOne(_ db: Database, _ edit: Edit, txId: String, canFold: Bool) throws {
    let rowKey: StatementArguments = [edit.collection, edit.key]
    let stored = try String.fetchOne(
        db, sql: "SELECT data FROM rows WHERE collection_id = ? AND key = ?", arguments: rowKey
    )
    let payload: String
    let type: String
    if let row = edit.row {
        payload = try encode(row)
        type = stored == nil ? "insert" : "update"
    } else if let stored {
        payload = stored
        type = "delete"
    } else {
        return
    }

    let eventId = newId()
    let queued = try Row.fetchOne(
        db,
        sql: "SELECT * FROM outbox WHERE collection_id = ? AND key = ? ORDER BY local_seq DESC LIMIT 1",
        arguments: rowKey
    )
    if canFold, edit.row != nil, let queued, try isFoldable(db, queued) {
        try db.execute(
            sql: "UPDATE outbox SET event_id = ?, payload = ? WHERE local_seq = ?",
            arguments: [eventId, payload, queued["local_seq"] as Int64]
        )
    } else {
        try db.execute(
            sql: """
                INSERT INTO outbox
                  (event_id, collection_id, key, type, payload, base_version, tx_id, timestamp)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
            arguments: [
                eventId, edit.collection, edit.key, type, payload,
                try head(db, edit.collection, edit.key)?.version, txId, now(),
            ]
        )
    }
    try setRow(db, edit.collection, edit.key, edit.row == nil ? nil : payload)
    // applied_global_seq stays as it is: the row still contains those events.
    try db.execute(
        sql: """
            INSERT INTO row_versions (collection_id, key, version) VALUES (?, ?, ?)
            ON CONFLICT DO UPDATE SET version = excluded.version, global_seq = NULL
            """,
        arguments: [edit.collection, edit.key, eventId]
    )
}

/// Only an event that never left the device, and shares its transaction with no
/// other row, may be rewritten.
private func isFoldable(_ db: Database, _ queued: Row) throws -> Bool {
    let type: String = queued["type"]
    let lastAttemptAt: Int64? = queued["last_attempt_at"]
    if type == "delete" || lastAttemptAt != nil { return false }
    let txId: String = queued["tx_id"]
    return try Int.fetchOne(
        db, sql: "SELECT count(*) FROM outbox WHERE tx_id = ?", arguments: [txId]
    ) == 1
}

private func head(_ db: Database, _ collection: String, _ key: String) throws -> Head? {
    try Row.fetchOne(
        db,
        sql: "SELECT * FROM row_versions WHERE collection_id = ? AND key = ?",
        arguments: [collection, key]
    ).map { row in
        Head(
            version: row["version"],
            globalSeq: row["global_seq"],
            appliedGlobalSeq: row["applied_global_seq"]
        )
    }
}

/// The whole row is replaced, so a removed field is really gone.
private func setRow(_ db: Database, _ collection: String, _ key: String, _ data: String?) throws {
    guard let data else {
        try db.execute(
            sql: "DELETE FROM rows WHERE collection_id = ? AND key = ?", arguments: [collection, key]
        )
        return
    }
    try db.execute(
        sql: """
            INSERT INTO rows (collection_id, key, data) VALUES (?, ?, ?)
            ON CONFLICT DO UPDATE SET data = excluded.data
            """,
        arguments: [collection, key, data]
    )
}

/// At least 50 events when there are that many, and never half a transaction.
private func nextBatch(_ db: Database) throws -> [OutboundEvent] {
    let clientId = try String.fetchOne(db, sql: "SELECT client_id FROM sync_meta") ?? ""
    let rows = try Row.fetchAll(
        db,
        sql: """
            SELECT * FROM outbox
            WHERE tx_id IN (SELECT tx_id FROM outbox ORDER BY local_seq LIMIT 50)
            ORDER BY local_seq
            """
    )
    return try rows.map { row in
        OutboundEvent(
            eventId: row["event_id"],
            collectionId: row["collection_id"],
            type: row["type"],
            key: row["key"],
            payload: try decode(row["payload"]),
            baseVersion: row["base_version"],
            txId: row["tx_id"],
            clientId: clientId,
            timestamp: row["timestamp"]
        )
    }
}

private func confirm(_ db: Database, _ event: OutboundEvent, globalSeq: Int64) throws {
    try db.execute(sql: "DELETE FROM outbox WHERE event_id = ?", arguments: [event.eventId])
    if let head = try head(db, event.collectionId, event.key), head.version != event.eventId {
        if head.globalSeq == nil {
            // The row shows a newer edit that was built on this one.
            try raiseApplied(db, event.collectionId, event.key, globalSeq)
            return
        }
        if globalSeq <= head.appliedGlobalSeq { return }
    }
    // A pulled event may have covered this edit meanwhile. The edit is newer.
    try applyServerVersion(
        db, event.collectionId, event.key, event.type, event.payload, event.eventId, globalSeq
    )
}

private func applyServerVersion(
    _ db: Database, _ collection: String, _ key: String, _ type: String, _ payload: JSONRow,
    _ eventId: String, _ globalSeq: Int64
) throws {
    try setRow(db, collection, key, type == "delete" ? nil : encode(payload))
    try db.execute(
        sql: """
            INSERT INTO row_versions (collection_id, key, version, global_seq, applied_global_seq)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT DO UPDATE SET version = excluded.version,
              global_seq = excluded.global_seq, applied_global_seq = excluded.applied_global_seq
            """,
        arguments: [collection, key, eventId, globalSeq, globalSeq]
    )
}

private func raiseApplied(
    _ db: Database, _ collection: String, _ key: String, _ globalSeq: Int64
) throws {
    try db.execute(
        sql: """
            UPDATE row_versions SET applied_global_seq = max(applied_global_seq, ?)
            WHERE collection_id = ? AND key = ?
            """,
        arguments: [globalSeq, collection, key]
    )
}

/// The server refused the event for good. The app decides what to do with it.
private func park(_ db: Database, _ event: OutboundEvent, _ failure: PushAnswer.Failure) throws {
    let queued = try Row.fetchOne(
        db, sql: "SELECT base_version FROM outbox WHERE event_id = ?", arguments: [event.eventId]
    )
    if let queued {
        let base: String? = queued["base_version"]
        // Refused for being based on an event that was refused in this same answer.
        // It has a new base by now and is sent again.
        if base != event.baseVersion { return }
    }

    try db.execute(sql: "DELETE FROM outbox WHERE event_id = ?", arguments: [event.eventId])
    try db.execute(
        sql: "INSERT OR REPLACE INTO dead_letters VALUES (?, ?, ?, ?, ?, ?, ?)",
        arguments: [
            event.eventId, event.collectionId, event.key, event.type, try encode(event.payload),
            failure.message ?? "rejected", failure.code,
        ]
    )
    // No edit, queued or still to come, may be based on an event the server never took.
    try db.execute(
        sql: """
            UPDATE outbox SET base_version = ?
            WHERE collection_id = ? AND key = ? AND base_version = ?
            """,
        arguments: [event.baseVersion, event.collectionId, event.key, event.eventId]
    )
    let rowAndVersion: StatementArguments = [event.collectionId, event.key, event.eventId]
    if let baseVersion = event.baseVersion {
        try db.execute(
            sql: "UPDATE row_versions SET version = ? WHERE collection_id = ? AND key = ? AND version = ?",
            arguments: [baseVersion] + rowAndVersion
        )
    } else {
        try db.execute(
            sql: "DELETE FROM row_versions WHERE collection_id = ? AND key = ? AND version = ?",
            arguments: rowAndVersion
        )
    }
}

private func applyPulled(_ db: Database, _ event: PullPage.Event) throws {
    let head = try head(db, event.collectionId, event.key)
    if let head, event.globalSeq <= head.appliedGlobalSeq { return }

    let isQueuedHere = try Bool.fetchOne(
        db, sql: "SELECT EXISTS (SELECT 1 FROM outbox WHERE event_id = ?)", arguments: [event.eventId]
    ) ?? false
    if isQueuedHere, let head, head.globalSeq == nil, head.version != event.eventId {
        // Our own event came back because its push answer was lost. The row
        // already shows a newer edit that was built on it.
        try raiseApplied(db, event.collectionId, event.key, event.globalSeq)
        return
    }
    try applyServerVersion(
        db, event.collectionId, event.key, event.type, event.payload, event.eventId, event.globalSeq
    )
}

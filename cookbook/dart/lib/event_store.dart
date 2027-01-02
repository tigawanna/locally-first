import 'dart:async';
import 'dart:convert';

import 'package:sqlite3/sqlite3.dart';
import 'package:uuid/uuid.dart';

typedef Json = Map<String, Object?>;

/// Sends JSON to the sync server and returns the decoded answer.
abstract interface class SyncTransport {
  Future<Json> push(List<Json> events);
  Future<Json> pull(int since);
}

class BackendMismatchError implements Exception {}

class EventStore {
  EventStore(this._db, this._transport, String schemaSql) {
    _db.execute('PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;');
    _db.execute(schemaSql);
    _db.execute('INSERT OR IGNORE INTO sync_meta (id, client_id) VALUES (1, ?)', [
      const Uuid().v7(),
    ]);
  }

  final Database _db;
  final SyncTransport _transport;
  final _changes = StreamController<Set<String>>.broadcast();
  Future<void>? _runningSync;

  /// package:sqlite3 is synchronous, so nothing can run between BEGIN and COMMIT.
  T _transaction<T>(T Function() body) {
    _db.execute('BEGIN IMMEDIATE');
    try {
      final result = body();
      _db.execute('COMMIT');
      return result;
    } catch (_) {
      _db.execute('ROLLBACK');
      rethrow;
    }
  }

  // Reading

  List<Json> readAll(String collection) => [
    for (final row in _db.select('SELECT data FROM rows WHERE collection_id = ? ORDER BY key', [
      collection,
    ]))
      jsonDecode(row['data'] as String) as Json,
  ];

  Map<String, Json> readKeyed(String collection) => {
    for (final row in _db.select('SELECT key, data FROM rows WHERE collection_id = ?', [
      collection,
    ]))
      row['key'] as String: jsonDecode(row['data'] as String) as Json,
  };

  /// The rows now, and again after every commit that touched the collection.
  Stream<List<Json>> watchAll(String collection) => Stream.multi((listener) {
    final subscription = _changes.stream
        .where((changed) => changed.contains(collection))
        .listen((_) => listener.add(readAll(collection)));
    listener.onCancel = subscription.cancel;
    listener.add(readAll(collection));
  });

  // Writing

  void put(String collection, String key, Json row) => write([(collection, key, row)]);
  void remove(String collection, String key) => write([(collection, key, null)]);

  /// All edits commit together and reach the server together. A null row deletes.
  void write(List<(String collection, String key, Json? row)> edits) {
    final txId = const Uuid().v7();
    _transaction(() {
      for (final (collection, key, row) in edits) {
        _writeOne(collection, key, row, txId, canFold: edits.length == 1);
      }
    });
    _changes.add({for (final (collection, _, _) in edits) collection});
  }

  void _writeOne(String collection, String key, Json? row, String txId, {required bool canFold}) {
    final stored = _db.select('SELECT data FROM rows WHERE collection_id = ? AND key = ?', [
      collection,
      key,
    ]).firstOrNull;
    if (row == null && stored == null) return;

    final eventId = const Uuid().v7();
    final payload = row == null ? stored!['data'] as String : jsonEncode(row);
    final queued = _db.select(
      'SELECT * FROM outbox WHERE collection_id = ? AND key = ? ORDER BY local_seq DESC LIMIT 1',
      [collection, key],
    ).firstOrNull;

    if (canFold && row != null && queued != null && _isFoldable(queued)) {
      _db.execute('UPDATE outbox SET event_id = ?, payload = ? WHERE local_seq = ?', [
        eventId,
        payload,
        queued['local_seq'],
      ]);
    } else {
      final head = _head(collection, key);
      _db.execute(
        'INSERT INTO outbox (event_id, collection_id, key, type, payload, base_version, tx_id, timestamp) '
        'VALUES (?, ?, ?, ?, ?, ?, ?, ?)',
        [
          eventId,
          collection,
          key,
          _typeOf(row, stored),
          payload,
          head?['version'],
          txId,
          DateTime.now().millisecondsSinceEpoch,
        ],
      );
    }
    _setRow(collection, key, row);
    // applied_global_seq stays as it is: the row still contains those events.
    _db.execute(
      'INSERT INTO row_versions (collection_id, key, version) VALUES (?, ?, ?) '
      'ON CONFLICT DO UPDATE SET version = excluded.version, global_seq = NULL',
      [collection, key, eventId],
    );
  }

  String _typeOf(Json? row, Row? stored) {
    if (row == null) return 'delete';
    return stored == null ? 'insert' : 'update';
  }

  /// Only an event that never left the device, and shares its transaction with
  /// no other row, may be rewritten.
  bool _isFoldable(Row queued) {
    if (queued['type'] == 'delete' || queued['last_attempt_at'] != null) return false;
    final sameTransaction = _db.select('SELECT count(*) AS count FROM outbox WHERE tx_id = ?', [
      queued['tx_id'],
    ]).first;
    return sameTransaction['count'] == 1;
  }

  Row? _head(String collection, String key) => _db.select(
    'SELECT * FROM row_versions WHERE collection_id = ? AND key = ?',
    [collection, key],
  ).firstOrNull;

  void _setRow(String collection, String key, Json? row) {
    if (row == null) {
      _db.execute('DELETE FROM rows WHERE collection_id = ? AND key = ?', [collection, key]);
      return;
    }
    // The whole row is replaced, so a removed field is really gone.
    _db.execute(
      'INSERT INTO rows (collection_id, key, data) VALUES (?, ?, ?) '
      'ON CONFLICT DO UPDATE SET data = excluded.data',
      [collection, key, jsonEncode(row)],
    );
  }

  // Syncing

  /// Pushes, then pulls. A call during a running sync joins that sync.
  Future<void> sync() => _runningSync ??= _pushThenPull().whenComplete(() => _runningSync = null);

  Future<void> _pushThenPull() async {
    if (_nextBatch().isNotEmpty) {
      _requireKnownBackend(await _transport.pull(_meta()['pull_cursor'] as int));
    }
    while (await _pushBatch()) {}
    while (await _pullPage()) {}
  }

  Row _meta() => _db.select('SELECT * FROM sync_meta WHERE id = 1').first;

  void _requireKnownBackend(Json answer) {
    final received = answer['backendId'] as String?;
    final known = _meta()['backend_id'] as String?;
    if (known != null && received != known) throw BackendMismatchError();
    if (known == null && received != null) {
      _db.execute('UPDATE sync_meta SET backend_id = ? WHERE id = 1', [received]);
    }
  }

  /// At least 50 events when there are that many, and never half a transaction.
  ResultSet _nextBatch() => _db.select(
    'SELECT * FROM outbox WHERE tx_id IN (SELECT tx_id FROM outbox ORDER BY local_seq LIMIT 50) '
    'ORDER BY local_seq',
  );

  Future<bool> _pushBatch() async {
    final batch = _transaction(() {
      final events = _nextBatch();
      // Written before sending. From here on the server may have these events.
      for (final event in events) {
        _db.execute('UPDATE outbox SET last_attempt_at = ? WHERE local_seq = ?', [
          DateTime.now().millisecondsSinceEpoch,
          event['local_seq'],
        ]);
      }
      return events;
    });
    if (batch.isEmpty) return false;

    final clientId = _meta()['client_id'];
    final answer = await _transport.push([
      for (final event in batch)
        {
          'eventId': event['event_id'],
          'collectionId': event['collection_id'],
          'type': event['type'],
          'key': event['key'],
          'payload': jsonDecode(event['payload'] as String),
          'baseVersion': event['base_version'],
          'txId': event['tx_id'],
          'clientId': clientId,
          'schemaVersion': 1,
          'timestamp': event['timestamp'],
        },
    ]);

    final sent = {for (final event in batch) event['event_id'] as String: event};
    final confirmed = (answer['confirmed'] as List? ?? const []).cast<Json>();
    final failed = (answer['failed'] as List? ?? const []).cast<Json>();
    var mustWait = confirmed.isEmpty && failed.isEmpty;
    _transaction(() {
      for (final confirmation in confirmed) {
        final event = sent[confirmation['eventId']];
        if (event != null) _confirm(event, confirmation['globalSeq'] as int);
      }
      final failureById = {for (final failure in failed) failure['eventId']: failure};
      for (final event in batch) {
        final failure = failureById[event['event_id']];
        if (failure == null) continue;
        if (failure['retryable'] == true) {
          mustWait = true;
        } else {
          _park(event, failure);
        }
      }
    });
    _changes.add({for (final event in batch) event['collection_id'] as String});
    return !mustWait;
  }

  void _confirm(Row event, int globalSeq) {
    final collection = event['collection_id'] as String;
    final key = event['key'] as String;
    _db.execute('DELETE FROM outbox WHERE event_id = ?', [event['event_id']]);
    final head = _head(collection, key);
    final isNewest = head != null && head['version'] == event['event_id'];
    if (isNewest) {
      // A pulled event may have covered this edit meanwhile. The edit is newer.
      _applyServerVersion(collection, key, event, globalSeq);
    } else if (head != null && head['global_seq'] == null) {
      _raiseApplied(collection, key, globalSeq);
    } else if (head == null || globalSeq > (head['applied_global_seq'] as int)) {
      _applyServerVersion(collection, key, event, globalSeq);
    }
  }

  void _applyServerVersion(String collection, String key, Row event, int globalSeq) {
    final payload = jsonDecode(event['payload'] as String) as Json;
    _setRow(collection, key, event['type'] == 'delete' ? null : payload);
    _setServerHead(collection, key, event['event_id'] as String, globalSeq);
  }

  void _setServerHead(String collection, String key, String eventId, int globalSeq) => _db.execute(
    'INSERT INTO row_versions (collection_id, key, version, global_seq, applied_global_seq) '
    'VALUES (?, ?, ?, ?, ?) ON CONFLICT DO UPDATE SET version = excluded.version, '
    'global_seq = excluded.global_seq, applied_global_seq = excluded.applied_global_seq',
    [collection, key, eventId, globalSeq, globalSeq],
  );

  void _raiseApplied(String collection, String key, int globalSeq) => _db.execute(
    'UPDATE row_versions SET applied_global_seq = max(applied_global_seq, ?) '
    'WHERE collection_id = ? AND key = ?',
    [globalSeq, collection, key],
  );

  /// The server refused the event for good. The app decides what to do with it.
  void _park(Row event, Json failure) {
    final queued = _db.select('SELECT base_version FROM outbox WHERE event_id = ?', [
      event['event_id'],
    ]).firstOrNull;
    // Refused for being based on an event that was refused in this same answer.
    // It has a new base by now and is sent again.
    if (queued != null && queued['base_version'] != event['base_version']) return;

    _db.execute('DELETE FROM outbox WHERE event_id = ?', [event['event_id']]);
    _db.execute('INSERT OR REPLACE INTO dead_letters VALUES (?, ?, ?, ?, ?, ?, ?)', [
      event['event_id'],
      event['collection_id'],
      event['key'],
      event['type'],
      event['payload'],
      failure['message'] ?? 'rejected',
      failure['code'],
    ]);
    // No edit, queued or still to come, may be based on an event the server never took.
    _db.execute(
      'UPDATE outbox SET base_version = ? WHERE collection_id = ? AND key = ? AND base_version = ?',
      [event['base_version'], event['collection_id'], event['key'], event['event_id']],
    );
    final row = [event['collection_id'], event['key'], event['event_id']];
    if (event['base_version'] == null) {
      _db.execute(
        'DELETE FROM row_versions WHERE collection_id = ? AND key = ? AND version = ?',
        row,
      );
    } else {
      _db.execute(
        'UPDATE row_versions SET version = ? WHERE collection_id = ? AND key = ? AND version = ?',
        [event['base_version'], ...row],
      );
    }
  }

  Future<bool> _pullPage() async {
    final since = _meta()['pull_cursor'] as int;
    final page = await _transport.pull(since);
    _requireKnownBackend(page);
    final events = (page['events'] as List).cast<Json>()
      ..sort((a, b) => (a['globalSeq'] as int).compareTo(b['globalSeq'] as int));
    if (events.isEmpty) return false;

    _transaction(() {
      events.forEach(_applyPulled);
      // Rows and cursor commit together, so a crash repeats the page or skips it.
      _db.execute('UPDATE sync_meta SET pull_cursor = ? WHERE id = 1', [events.last['globalSeq']]);
    });
    _changes.add({for (final event in events) event['collectionId'] as String});
    return page['hasMore'] == true;
  }

  void _applyPulled(Json event) {
    final collection = event['collectionId'] as String;
    final key = event['key'] as String;
    final globalSeq = event['globalSeq'] as int;
    final head = _head(collection, key);
    if (head != null && globalSeq <= (head['applied_global_seq'] as int)) return;

    final isQueuedHere = _db.select('SELECT 1 FROM outbox WHERE event_id = ?', [
      event['eventId'],
    ]).isNotEmpty;
    final hasNewerEdit =
        head != null && head['global_seq'] == null && head['version'] != event['eventId'];
    if (isQueuedHere && hasNewerEdit) {
      // Our own event came back because its push answer was lost. The row
      // already shows a newer edit that was built on it.
      _raiseApplied(collection, key, globalSeq);
      return;
    }
    _setRow(collection, key, event['type'] == 'delete' ? null : event['payload'] as Json);
    _setServerHead(collection, key, event['eventId'] as String, globalSeq);
  }
}

import 'dart:io';
import 'dart:math';

import 'package:cookbook/event_store.dart';
import 'package:sqlite3/sqlite3.dart';

/// An in-memory sync server that can lose answers.
class FakeServer implements SyncTransport {
  final events = <Json>[];
  String backendId = 'server-1';
  bool loseNextPushAnswer = false;
  bool refuseNextPush = false;
  bool strict = false;
  bool Function(Json payload) isInvalid = (_) => false;
  bool cutOffAfterPush = false;
  bool _isCutOff = false;

  /// Accepts this many events of the next push and asks to retry the rest.
  int? acceptOnly;
  void Function()? duringPush;

  @override
  Future<Json> push(List<Json> sent) async {
    if (refuseNextPush) {
      refuseNextPush = false;
      throw const SocketException('refused');
    }
    final confirmed = <Json>[];
    final failed = <Json>[];
    for (final (index, event) in sent.indexed) {
      if (acceptOnly != null && index >= acceptOnly!) {
        failed.add({'eventId': event['eventId'], 'message': 'busy', 'retryable': true});
        continue;
      }
      final known = events.where((stored) => stored['eventId'] == event['eventId']).firstOrNull;
      final head = events.where((stored) => stored['key'] == event['key']).lastOrNull;
      final base = event['baseVersion'];
      if (known == null && strict && base != null && head?['eventId'] != base) {
        failed.add({
          'eventId': event['eventId'],
          'message': 'changed',
          'code': 'CONFLICT',
          'retryable': false,
        });
        continue;
      }
      if (known == null && isInvalid(event['payload'] as Json)) {
        failed.add({'eventId': event['eventId'], 'message': 'invalid', 'retryable': false});
        continue;
      }
      final stored = known ?? {...event, 'globalSeq': events.length + 1};
      if (known == null) events.add(stored);
      confirmed.add({'eventId': event['eventId'], 'globalSeq': stored['globalSeq']});
    }
    duringPush?.call();
    duringPush = null;
    _isCutOff = cutOffAfterPush;
    if (loseNextPushAnswer) {
      loseNextPushAnswer = false;
      throw const SocketException('answer lost');
    }
    return {'confirmed': confirmed, 'failed': failed};
  }

  @override
  Future<Json> pull(int since) async {
    if (_isCutOff) throw const SocketException('offline');
    final rest = events.where((event) => (event['globalSeq'] as int) > since).toList();
    final page = [
      for (final event in rest.take(2)) {...event}..remove('clientId'),
    ];
    return {'events': page, 'cursor': 0, 'hasMore': rest.length > 2, 'backendId': backendId};
  }
}

int failures = 0;
void check(String name, Object? actual, Object? expected) {
  final ok = '$actual' == '$expected';
  if (!ok) failures++;
  stdout.writeln('${ok ? 'ok  ' : 'FAIL'} $name${ok ? '' : ': $actual, expected $expected'}');
}

Future<void> trySync(EventStore store) async {
  try {
    await store.sync();
  } on SocketException catch (_) {}
}

Future<void> main() async {
  final schema = File('../schema.sql').readAsStringSync();
  EventStore open(FakeServer server) => EventStore(sqlite3.openInMemory(), server, schema);
  Json note(String title, [String? color]) => {'id': 'a', 'title': title, 'color': ?color};

  var server = FakeServer();
  var a = open(server), b = open(server);
  a.put('notes', 'a', note('old', 'blue'));
  server.duringPush = () => a.put('notes', 'a', note('new', 'blue'));
  await a.sync();
  check('edit during a push stays', a.readAll('notes'), [note('new', 'blue')]);
  await b.sync();
  check('and reaches the other device', b.readAll('notes'), [note('new', 'blue')]);
  a.put('notes', 'a', note('new'));
  await a.sync();
  await b.sync();
  check('a removed field is gone everywhere', b.readAll('notes'), [note('new')]);
  a.remove('notes', 'a');
  await a.sync();
  await b.sync();
  check('a delete arrives', b.readAll('notes'), []);
  a.put('notes', 'p', note('from a'));
  await a.sync();
  await b.sync();
  b.put('notes', 'p', note('edited by b'));
  b.remove('notes', 'p');
  await b.sync();
  await a.sync();
  check('so does a delete of a row the other device wrote', a.readAll('notes'), []);

  final seen = <int>[];
  final watch = a.watchAll('notes').listen((rows) => seen.add(rows.length));
  await Future<void>.delayed(Duration.zero);
  a.put('notes', 'w', note('watched'));
  await Future<void>.delayed(Duration.zero);
  a.remove('notes', 'w');
  await Future<void>.delayed(Duration.zero);
  await watch.cancel();
  check('a watcher sees every commit', seen, [0, 1, 0]);

  server = FakeServer()..strict = true;
  a = open(server);
  a.put('notes', 'a', note('zero'));
  await a.sync();
  a.put('notes', 'a', note('one'));
  server.loseNextPushAnswer = true;
  await trySync(a);
  a.put('notes', 'a', note('two'));
  await a.sync();
  check('edit after a lost answer stays', a.readAll('notes'), [note('two')]);
  check('and does not conflict with itself', server.events.last['payload'], note('two'));

  server.isInvalid = (payload) => payload['title'] == 'invalid';
  a.put('notes', 'a', note('invalid'));
  server.duringPush = () => a.put('notes', 'a', note('valid'));
  await a.sync();
  await a.sync();
  check('edit during a rejection arrives', server.events.last['payload'], note('valid'));
  a.put('notes', 'a', note('invalid'));
  a.write([('notes', 'a', note('valid again')), ('notes', 'b', note('other row'))]);
  await a.sync();
  final newest = server.events.where((event) => event['key'] == 'a').last;
  check('so does an edit queued behind it', newest['payload'], note('valid again'));

  server.backendId = 'other';
  a.put('notes', 'a', note('three'));
  final before = server.events.length;
  var refused = false;
  try {
    await a.sync();
  } on BackendMismatchError {
    refused = true;
  }
  check('another server gets nothing', [refused, server.events.length], [true, before]);

  var bad = 0;
  const runs = 2500;
  for (var seed = 1; seed <= runs; seed++) {
    final random = Random(seed);
    final shared = FakeServer()..strict = seed.isEven;
    final devices = [open(shared), open(shared)];
    final log = <String>[];
    var problem = '';
    for (var stepIndex = 0; stepIndex < 14; stepIndex++) {
      final which = random.nextInt(2);
      final device = devices[which];
      // Each device owns its own rows, so every edit must survive.
      final key = '$which-${random.nextInt(2)}';
      final row = <String, Object?>{
        'id': key,
        'step': stepIndex,
        if (random.nextBool()) 'extra': stepIndex,
      };
      final action = random.nextInt(8);
      if (action < 3) {
        device.put('notes', key, row);
      } else if (action == 3) {
        device.remove('notes', key);
      } else if (action == 4) {
        device.write([
          ('notes', '$which-0', {'id': 0, 's': stepIndex}),
          ('notes', '$which-1', {'id': 1, 's': stepIndex}),
        ]);
      } else {
        shared.loseNextPushAnswer = action == 5;
        shared.refuseNextPush = action == 6;
        shared.cutOffAfterPush = random.nextInt(3) == 0;
        if (action == 7) shared.acceptOnly = random.nextInt(2);
        if (random.nextInt(3) == 0) shared.duringPush = () => device.put('notes', key, row);
        await trySync(device);
        shared
          ..loseNextPushAnswer = false
          ..cutOffAfterPush = false
          .._isCutOff = false
          ..acceptOnly = null
          ..refuseNextPush = false
          ..duringPush = null;
      }
      log.add('$which:$action:$key');
    }
    Map<String, String> ownRows(int i) => {
      for (final row in devices[i].readKeyed('notes').entries)
        if (row.key.startsWith('$i-')) row.key: '${row.value}',
    };
    final expected = {...ownRows(0), ...ownRows(1)};
    for (var round = 0; round < 3; round++) {
      for (final device in devices) {
        await device.sync();
      }
    }
    for (final device in devices) {
      final rows = {for (final row in device.readKeyed('notes').entries) row.key: '${row.value}'};
      final same =
          rows.length == expected.length && rows.entries.every((r) => expected[r.key] == r.value);
      if (!same) problem = 'device shows $rows, owed $expected';
    }
    if (problem.isNotEmpty) {
      bad++;
      if (bad <= 2) stdout.writeln('seed $seed $log\n  $problem');
    }
  }
  check('$runs random histories, failures', bad, 0);
  exit(failures == 0 ? 0 : 1);
}

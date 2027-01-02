@TestOn('vm')
library;

import 'dart:convert';
import 'dart:io';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

OutboxEntry entry(String id, {int attempts = 0, String note = ''}) =>
    OutboxEntry(
      id: id,
      type: 't',
      payload: {'note': note},
      createdAt: DateTime.utc(2026, 12, 12),
      attempts: attempts,
    );

void main() {
  late Directory directory;
  late File file;

  setUp(() async {
    directory = await Directory.systemTemp.createTemp('write_outbox_test');
    file = File('${directory.path}/outbox.jsonl');
  });

  tearDown(() => directory.delete(recursive: true));

  Future<List<String>> idsOnDisk() async => [
    for (final entry in await FileOutboxStore(file).loadAll()) entry.id,
  ];

  test('a file that does not exist is an empty outbox', () async {
    expect(await FileOutboxStore(file).loadAll(), isEmpty);
    expect(file.existsSync(), isFalse);
  });

  test('entries survive a restart, in the order they were saved', () async {
    final store = FileOutboxStore(file);
    await store.put(entry('b'));
    await store.put(entry('a'));
    await store.put(entry('c'));

    expect(await idsOnDisk(), ['b', 'a', 'c']);
  });

  test('a replaced entry keeps its place', () async {
    final store = FileOutboxStore(file);
    await store.put(entry('a'));
    await store.put(entry('b'));
    await store.put(entry('a', attempts: 1));

    final restarted = await FileOutboxStore(file).loadAll();
    expect(restarted.map((e) => e.id), ['a', 'b']);
    expect(restarted.first.attempts, 1);
  });

  test('removes an entry and ignores an unknown id', () async {
    final store = FileOutboxStore(file);
    await store.put(entry('a'));
    await store.put(entry('b'));
    await store.remove('a');
    await store.remove('never-there');

    expect(await idsOnDisk(), ['b']);
  });

  test('removing an unknown id does not create the file', () async {
    await FileOutboxStore(file).remove('never-there');

    expect(file.existsSync(), isFalse);
  });

  test('hands out a copy of the list', () async {
    final store = FileOutboxStore(file);
    await store.put(entry('a'));
    (await store.loadAll()).clear();

    expect(await store.loadAll(), hasLength(1));
  });

  test('creates the directory with the first entry', () async {
    final nested = File('${directory.path}/not/there/yet/outbox.jsonl');
    await FileOutboxStore(nested).put(entry('a'));

    expect(await FileOutboxStore(nested).loadAll(), hasLength(1));
  });

  test(
    'writes one JSON object per line and leaves no temporary file',
    () async {
      final store = FileOutboxStore(file);
      await store.put(entry('a', note: 'first line\nsecond line'));
      await store.put(entry('b'));

      final lines = await file.readAsLines();
      expect(lines, hasLength(2));
      expect((jsonDecode(lines.first) as Map<String, Object?>)['id'], 'a');
      expect(directory.listSync().map((f) => f.uri.pathSegments.last), [
        'outbox.jsonl',
      ]);

      final restarted = await FileOutboxStore(file).loadAll();
      expect(restarted.first.payload['note'], 'first line\nsecond line');
    },
  );

  test('changes that overlap are all saved', () async {
    final store = FileOutboxStore(file);
    await Future.wait([for (var i = 0; i < 20; i++) store.put(entry('e$i'))]);
    await Future.wait([for (var i = 0; i < 20; i += 2) store.remove('e$i')]);

    expect(await idsOnDisk(), [for (var i = 1; i < 20; i += 2) 'e$i']);
  });

  test('a blank line is skipped', () async {
    await FileOutboxStore(file).put(entry('a'));
    await file.writeAsString('\n', mode: FileMode.append);

    expect(await idsOnDisk(), ['a']);
  });

  group('a damaged file', () {
    setUp(() async {
      await FileOutboxStore(file).put(entry('a'));
      await file.writeAsString('{"id": "half a li', mode: FileMode.append);
    });

    test('is reported instead of being read as empty', () async {
      await expectLater(FileOutboxStore(file).loadAll(), throwsFormatException);
    });

    test('is not overwritten by a later change', () async {
      final store = FileOutboxStore(file);
      final before = await file.readAsString();

      await expectLater(store.put(entry('b')), throwsFormatException);
      await expectLater(store.remove('a'), throwsFormatException);

      expect(await file.readAsString(), before);
    });

    test('is read again once it has been repaired', () async {
      final store = FileOutboxStore(file);
      await expectLater(store.loadAll(), throwsFormatException);

      final lines = await file.readAsLines();
      await file.writeAsString('${lines.first}\n');

      expect((await store.loadAll()).single.id, 'a');
    });
  });

  test('a line that is JSON but not an entry is reported', () async {
    await file.writeAsString('[1, 2, 3]\n');

    await expectLater(FileOutboxStore(file).loadAll(), throwsFormatException);
  });

  group('a change that cannot be saved', () {
    test('throws, is not kept, and does not block the next one', () async {
      final store = FileOutboxStore(file);
      await store.put(entry('a'));

      // A directory in the place of the temporary file makes the write fail.
      final inTheWay = Directory('${file.path}.tmp');
      await inTheWay.create();
      await expectLater(
        store.put(entry('b')),
        throwsA(isA<FileSystemException>()),
      );
      expect((await store.loadAll()).map((e) => e.id), ['a']);
      await inTheWay.delete();

      await store.put(entry('c'));
      expect((await store.loadAll()).map((e) => e.id), ['a', 'c']);
      expect(await idsOnDisk(), ['a', 'c']);
    });

    test('a payload that is not JSON is refused on put', () async {
      final store = FileOutboxStore(file);
      final notJson = OutboxEntry(
        id: 'bad',
        type: 't',
        payload: {'when': DateTime.utc(2026)},
        createdAt: DateTime.utc(2026, 12, 12),
      );

      await expectLater(
        store.put(notJson),
        throwsA(isA<JsonUnsupportedObjectError>()),
      );
      await store.put(entry('a'));

      expect(await idsOnDisk(), ['a']);
    });
  });

  test('an outbox picks up after a restart where it stopped', () async {
    final now = DateTime.utc(2026, 12, 12, 9);
    final delivered = <String>[];

    final offline = Outbox(
      store: FileOutboxStore(file),
      send: (_) async => const SendResult.retry('offline'),
      now: () => now,
    );
    await offline.add('booking.create', {'serviceId': 'wash'}, id: 'w1');
    await offline.add('booking.create', {'serviceId': 'wax'}, id: 'w2');
    expect((await offline.flush()).waiting, 2);

    // A new process: new store, new outbox, same file, five minutes later.
    final online = Outbox(
      store: FileOutboxStore(file),
      send: (entry) async {
        delivered.add('${entry.id}:${entry.attempts}');
        return const SendResult.done();
      },
      now: () => now.add(const Duration(minutes: 5)),
    );
    final report = await online.flush();

    expect(delivered, ['w1:1', 'w2:0']);
    expect(report.isDrained, isTrue);
    expect(await file.readAsString(), isEmpty);
  });

  test('a merged write survives a restart as one write', () async {
    Map<String, Object?>? merge(OutboxEntry waiting, OutboxEntry added) => {
      ...waiting.payload,
      ...added.payload,
    };
    final delivered = <Map<String, Object?>>[];

    final offline = Outbox(
      store: FileOutboxStore(file),
      send: (_) async => const SendResult.retry('offline'),
      coalesce: merge,
    );
    final first = await offline.add('profile.update', {'name': 'A'});
    await offline.add('profile.update', {'city': 'X'});
    expect(await idsOnDisk(), [first.id]);

    // A new process: the hook is passed again, the merged write is there.
    final online = Outbox(
      store: FileOutboxStore(file),
      send: (entry) async {
        delivered.add(entry.payload);
        return const SendResult.done();
      },
      coalesce: merge,
    );
    await online.add('profile.update', {'zip': '1'});
    final report = await online.flush();

    expect(delivered, [
      {'name': 'A', 'city': 'X', 'zip': '1'},
    ]);
    expect(report.isDrained, isTrue);
    expect(await file.readAsString(), isEmpty);
  });

  group('dropExpired on a file', () {
    final start = DateTime.utc(2026, 12, 12, 9);
    final tenPast = start.add(const Duration(minutes: 10));
    late DateTime now;

    setUp(() => now = start);

    Outbox outboxOnFile(SendResult Function(OutboxEntry entry) send) => Outbox(
      store: FileOutboxStore(file),
      send: (entry) async => send(entry),
      now: () => now,
    );

    test('a write that got too old is gone from the file', () async {
      final outbox = outboxOnFile((_) => const SendResult.unreachable());
      await outbox.add('booking.create', const {}, id: 'keep');
      await outbox.add(
        'booking.late',
        const {},
        id: 'late',
        expiresAt: tenPast,
      );
      await outbox.add('booking.note', const {}, id: 'also');
      expect(await idsOnDisk(), ['keep', 'late', 'also']);

      now = tenPast;
      final dropped = await outbox.dropExpired();

      expect(dropped.single.entry.id, 'late');
      expect(dropped.single.expired, isTrue);
      expect(await idsOnDisk(), ['keep', 'also']);
    });

    test('a write that is not too old yet keeps its time on disk', () async {
      final outbox = outboxOnFile((_) => const SendResult.unreachable());
      await outbox.add(
        'booking.late',
        const {},
        id: 'late',
        expiresAt: tenPast,
      );

      now = tenPast.subtract(const Duration(seconds: 1));
      expect(await outbox.dropExpired(), isEmpty);

      final onDisk = await FileOutboxStore(file).loadAll();
      expect(onDisk.single.id, 'late');
      expect(onDisk.single.expiresAt, tenPast);
    });

    test('the only write in the file leaves an empty file', () async {
      final outbox = outboxOnFile((_) => const SendResult.unreachable());
      await outbox.add(
        'booking.late',
        const {},
        id: 'late',
        expiresAt: tenPast,
      );

      now = tenPast;
      expect(await outbox.dropExpired(), hasLength(1));

      expect(await file.readAsString(), isEmpty);
    });

    test('a new process drops what got too old while the app was closed, '
        'and sends the write behind it', () async {
      final offline = outboxOnFile((_) => const SendResult.unreachable());
      await offline.add(
        'booking.late',
        const {},
        id: 'late',
        lane: 'booking:42',
        expiresAt: tenPast,
      );
      await offline.add(
        'booking.cancel',
        const {},
        id: 'c',
        lane: 'booking:42',
      );
      expect((await offline.flush()).unreachable, isTrue);

      // A new process: new store, new outbox, same file, an hour later.
      final delivered = <String>[];
      final later = Outbox(
        store: FileOutboxStore(file),
        send: (entry) async {
          delivered.add(entry.id);
          return const SendResult.done();
        },
        now: () => start.add(const Duration(hours: 1)),
      );
      final dropped = await later.dropExpired();

      expect(dropped.single.entry.id, 'late');
      expect(delivered, isEmpty);
      expect(await idsOnDisk(), ['c']);

      final report = await later.flush();
      expect(delivered, ['c']);
      expect(report.dropped, isEmpty);
      expect(report.isDrained, isTrue);
      expect(await file.readAsString(), isEmpty);
    });
  });
}

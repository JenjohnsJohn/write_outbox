@TestOn('vm')
library;

import 'dart:convert';
import 'dart:io';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

OutboxEntry entry(String id, {int attempts = 0}) => OutboxEntry(
  id: id,
  type: 't',
  payload: {'n': id},
  createdAt: DateTime.utc(2026, 12, 24),
  attempts: attempts,
);

String line(String id, {int attempts = 0}) =>
    jsonEncode(entry(id, attempts: attempts).toJson());

void main() {
  late Directory directory;
  late File file;
  late File copy;

  setUp(() async {
    directory = await Directory.systemTemp.createTemp('write_outbox_recover');
    file = File('${directory.path}/outbox.jsonl');
    copy = File('${directory.path}/outbox.jsonl.damaged');
  });

  tearDown(() => directory.delete(recursive: true));

  Future<List<String>> idsOnDisk() async => [
    for (final entry in await FileOutboxStore(file).loadAll()) entry.id,
  ];

  List<String> filesInDirectory() =>
      [for (final f in directory.listSync()) f.uri.pathSegments.last]..sort();

  group('nothing to do', () {
    test('a file that does not exist stays away', () async {
      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 0);
      expect(recovery.wasDamaged, isFalse);
      expect(recovery.unreadable, isEmpty);
      expect(recovery.copy, isNull);
      expect(filesInDirectory(), isEmpty);
    });

    test('a file that can be read is not touched', () async {
      await file.writeAsString('${line('a')}\n\n${line('b')}\n');
      final before = await file.readAsBytes();
      final modified = file.lastModifiedSync();

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 2);
      expect(recovery.wasDamaged, isFalse);
      expect(recovery.copy, isNull);
      expect(await file.readAsBytes(), before);
      expect(file.lastModifiedSync(), modified);
      expect(filesInDirectory(), ['outbox.jsonl']);
    });

    test('an empty file is fine', () async {
      await file.writeAsString('');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 0);
      expect(recovery.wasDamaged, isFalse);
      expect(await file.readAsString(), isEmpty);
    });

    test('the store goes on as before', () async {
      final store = FileOutboxStore(file);
      await store.put(entry('a'));
      await store.recover();
      await store.put(entry('b'));

      expect(await idsOnDisk(), ['a', 'b']);
    });
  });

  group('half a line at the end', () {
    const half = '{"id": "half a li';

    setUp(() => file.writeAsString('${line('a')}\n$half'));

    test('keeps what can be read and says what could not', () async {
      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 1);
      expect(recovery.wasDamaged, isTrue);
      expect(recovery.unreadable, hasLength(1));
      expect(recovery.unreadable.single.number, 2);
      expect(recovery.unreadable.single.text, half);
      expect(recovery.unreadable.single.problem, isNotEmpty);
      expect(await idsOnDisk(), ['a']);
    });

    test('writes the file again with the readable entries only', () async {
      await FileOutboxStore(file).recover();

      expect(await file.readAsString(), '${line('a')}\n');
    });

    test('puts the file as it was next to it', () async {
      final before = await file.readAsBytes();

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.copy!.path, copy.path);
      expect(await copy.readAsBytes(), before);
      expect(filesInDirectory(), ['outbox.jsonl', 'outbox.jsonl.damaged']);
    });

    test('damagedCopy names that file', () {
      expect(FileOutboxStore(file).damagedCopy.path, copy.path);
    });

    test('a store that failed before works afterwards', () async {
      final store = FileOutboxStore(file);
      await expectLater(store.loadAll(), throwsFormatException);
      await expectLater(store.put(entry('b')), throwsFormatException);

      await store.recover();

      expect((await store.loadAll()).map((e) => e.id), ['a']);
      await store.put(entry('b'));
      await store.remove('a');
      expect(await idsOnDisk(), ['b']);
    });

    test('a second call finds nothing and leaves the copy', () async {
      final store = FileOutboxStore(file);
      await store.recover();
      final copied = await copy.readAsBytes();

      final again = await store.recover();

      expect(again.kept, 1);
      expect(again.wasDamaged, isFalse);
      expect(again.copy, isNull);
      expect(await copy.readAsBytes(), copied);
    });

    test('an older copy is replaced', () async {
      await copy.writeAsString('from an earlier recovery');
      final before = await file.readAsBytes();

      await FileOutboxStore(file).recover();

      expect(await copy.readAsBytes(), before);
    });

    test('a change that was started with it runs after it', () async {
      final store = FileOutboxStore(file);
      final recovering = store.recover();
      final putting = store.put(entry('b'));

      await Future.wait([recovering, putting]);

      expect(await idsOnDisk(), ['a', 'b']);
    });

    test('a change that failed just before does not stop it', () async {
      final store = FileOutboxStore(file);
      final failing = expectLater(store.put(entry('b')), throwsFormatException);
      final recovery = await store.recover();
      await failing;

      expect(recovery.kept, 1);
      expect(await idsOnDisk(), ['a']);
    });
  });

  group('what counts as unreadable', () {
    test('a line in the middle: the ones around it keep their order', () async {
      await file.writeAsString(
        '${line('c')}\nnot json at all\n${line('a')}\n${line('b')}\n',
      );

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 3);
      expect(recovery.unreadable.single.number, 2);
      expect(recovery.unreadable.single.text, 'not json at all');
      expect(await idsOnDisk(), ['c', 'a', 'b']);
    });

    test('JSON that is not an object', () async {
      await file.writeAsString('[1, 2, 3]\n${line('a')}\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.unreadable.single.number, 1);
      expect(recovery.unreadable.single.problem, 'Not an outbox entry');
      expect(await idsOnDisk(), ['a']);
    });

    test('an object without the fields of an entry', () async {
      await file.writeAsString('${line('a')}\n{"id": "x", "type": "t"}\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.unreadable.single.number, 2);
      expect(await idsOnDisk(), ['a']);
    });

    test('a field of the wrong type and a date that is none', () async {
      final wrongType = jsonEncode({...entry('x').toJson(), 'attempts': '3'});
      final noDate = jsonEncode({...entry('y').toJson(), 'createdAt': 'soon'});
      final noEnd = jsonEncode({...entry('z').toJson(), 'expiresAt': 7});
      await file.writeAsString('$wrongType\n$noDate\n$noEnd\n${line('a')}\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.unreadable.map((l) => l.number), [1, 2, 3]);
      expect(recovery.kept, 1);
      expect(await idsOnDisk(), ['a']);
    });

    test('bytes that are not UTF-8 spoil only their own line', () async {
      await file.writeAsBytes([
        ...utf8.encode('${line('a')}\n'),
        0x7B, 0xFF, 0xFE, 0x7D, 0x0A, // {..} with two bytes that are no text
        ...utf8.encode('${line('b')}\n'),
      ]);
      final store = FileOutboxStore(file);
      await expectLater(
        store.loadAll(),
        throwsA(isA<FileSystemException>()),
        reason: 'what the store says about such a file before recover',
      );

      final recovery = await store.recover();

      expect(recovery.kept, 2);
      expect(recovery.unreadable.single.number, 2);
      expect(recovery.unreadable.single.text, '{\u{FFFD}\u{FFFD}}');
      expect((await store.loadAll()).map((e) => e.id), ['a', 'b']);
      expect(await idsOnDisk(), ['a', 'b']);
    });

    test('a bad byte inside a text is not read as some other text', () async {
      final bytes = utf8.encode(line('x'));
      // The "x" of the payload becomes a byte that is no UTF-8.
      final at = bytes.lastIndexOf(0x78);
      await file.writeAsBytes([
        ...bytes.sublist(0, at),
        0xFF,
        ...bytes.sublist(at + 1),
        0x0A,
        ...utf8.encode('${line('a')}\n'),
      ]);

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 1);
      expect(recovery.unreadable.single.number, 1);
      expect(recovery.unreadable.single.text, contains('\u{FFFD}'));
      expect(await idsOnDisk(), ['a']);
    });

    test('lines that came into the file after it was loaded count', () async {
      final store = FileOutboxStore(file);
      await store.put(entry('a'));
      await file.writeAsString('${line('b')}\noops\n', mode: FileMode.append);

      final recovery = await store.recover();

      expect(recovery.kept, 2);
      expect((await store.loadAll()).map((e) => e.id), ['a', 'b']);
    });

    test('blank lines are skipped and still counted', () async {
      await file.writeAsString('\n${line('a')}\n   \n\noops\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 1);
      expect(recovery.unreadable.single.number, 5);
    });

    test('lines that end in \\r\\n are read', () async {
      await file.writeAsString('${line('a')}\r\noops\r\n${line('b')}\r\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 2);
      expect(recovery.unreadable.single.text, 'oops');
      expect(await file.readAsString(), '${line('a')}\n${line('b')}\n');
    });

    test('a readable last line without a line end is kept', () async {
      await file.writeAsString('oops\n${line('a')}');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 1);
      expect(recovery.unreadable.single.number, 1);
      expect(await idsOnDisk(), ['a']);
    });

    test(
      'an id that is there twice: the later line, the first place',
      () async {
        await file.writeAsString(
          '${line('a')}\n${line('b')}\noops\n${line('a', attempts: 2)}\n',
        );

        final recovery = await FileOutboxStore(file).recover();

        expect(recovery.kept, 2);
        final entries = await FileOutboxStore(file).loadAll();
        expect(entries.map((e) => e.id), ['a', 'b']);
        expect(entries.first.attempts, 2);
      },
    );

    test('nothing readable leaves an empty outbox and the copy', () async {
      await file.writeAsString('oops\n{"half":\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.kept, 0);
      expect(recovery.unreadable.map((l) => l.number), [1, 2]);
      expect(await file.readAsString(), isEmpty);
      expect(await copy.readAsString(), 'oops\n{"half":\n');
    });

    test('the list of lines cannot be changed', () async {
      await file.writeAsString('oops\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(recovery.unreadable.clear, throwsUnsupportedError);
    });
  });

  group('when the recovery itself fails', () {
    setUp(() => file.writeAsString('${line('a')}\noops\n'));

    test('no copy, no rewrite', () async {
      // A directory in the place of the copy makes copying fail.
      await Directory(copy.path).create();
      final before = await file.readAsBytes();
      final store = FileOutboxStore(file);

      await expectLater(store.recover(), throwsA(isA<FileSystemException>()));

      expect(await file.readAsBytes(), before);
      await expectLater(store.loadAll(), throwsFormatException);
    });

    test('a rewrite that fails leaves the file and can be repeated', () async {
      final inTheWay = Directory('${file.path}.tmp');
      await inTheWay.create();
      final before = await file.readAsBytes();
      final store = FileOutboxStore(file);

      await expectLater(store.recover(), throwsA(isA<FileSystemException>()));

      expect(await file.readAsBytes(), before);
      expect(await copy.readAsBytes(), before);
      await expectLater(store.loadAll(), throwsFormatException);

      await inTheWay.delete();
      final recovery = await store.recover();

      expect(recovery.kept, 1);
      expect(await copy.readAsBytes(), before);
      expect((await store.loadAll()).single.id, 'a');
    });

    test('a failed recovery does not block the next change', () async {
      await Directory(copy.path).create();
      final store = FileOutboxStore(file);
      await expectLater(store.recover(), throwsA(isA<FileSystemException>()));

      await file.writeAsString('${line('a')}\n');
      await store.put(entry('b'));

      expect(await idsOnDisk(), ['a', 'b']);
    });
  });

  test('an outbox sends what was kept, in order', () async {
    await file.writeAsString(
      '${line('w1')}\n{"id": "w2", "type"\n${line('w3')}\n',
    );
    final store = FileOutboxStore(file);
    final delivered = <String>[];
    final outbox = Outbox(
      store: store,
      send: (entry) async {
        delivered.add(entry.id);
        return const SendResult.done();
      },
    );
    await expectLater(outbox.pending(), throwsFormatException);
    await expectLater(outbox.flush(), throwsFormatException);

    final recovery = await store.recover();
    final report = await outbox.flush();

    expect(recovery.unreadable.single.number, 2);
    expect(delivered, ['w1', 'w3']);
    expect(report.isDrained, isTrue);
    expect(await copy.readAsString(), contains('"w2"'));
    await outbox.close();
  });

  group('toString', () {
    test('of a recovery that found nothing', () {
      expect(
        const OutboxFileRecovery(kept: 3).toString(),
        'OutboxFileRecovery(kept: 3, nothing unreadable)',
      );
    });

    test('of a recovery that rewrote the file', () async {
      await file.writeAsString('${line('a')}\noops\n${line('b')}\n');

      final recovery = await FileOutboxStore(file).recover();

      expect(
        recovery.toString(),
        'OutboxFileRecovery(kept: 2, unreadable: 1, copy: ${copy.path})',
      );
    });

    test('of a line', () {
      expect(
        const UnreadableLine(number: 4, text: 'x', problem: 'bad').toString(),
        'line 4: bad',
      );
    });
  });
}

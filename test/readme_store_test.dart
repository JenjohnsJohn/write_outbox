@TestOn('vm')
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

// The store the README shows under "Your own store", run against a
// stand-in for the preferences plugin. The class between the two marker
// lines is the README's code block, letter for letter; the first test
// compares them.
//
// What the tests are after: `put` and `remove` read the list, change it
// and write it back. Two of them that overlap - two `add`s that are not
// awaited, an `add` while a flush removes what it has sent - must not
// write over each other.

// readme:begin
final class PrefsOutboxStore implements OutboxStore {
  PrefsOutboxStore(this.prefs);

  final SharedPreferences prefs;
  static const _key = 'outbox';

  // The change before this one. Each waits for it, so two never overlap.
  Future<void> _last = Future.value();

  @override
  Future<List<OutboxEntry>> loadAll() async => [
    for (final row in prefs.getStringList(_key) ?? const <String>[])
      OutboxEntry.fromJson(jsonDecode(row) as Map<String, Object?>),
  ];

  @override
  Future<void> put(OutboxEntry entry) => _change((entries) {
    final index = entries.indexWhere((e) => e.id == entry.id);
    index == -1 ? entries.add(entry) : entries[index] = entry;
  });

  @override
  Future<void> remove(String id) =>
      _change((entries) => entries.removeWhere((e) => e.id == id));

  Future<void> _change(void Function(List<OutboxEntry> entries) change) {
    Future<void> run() async {
      final entries = await loadAll();
      change(entries);
      await prefs.setStringList(_key, [
        for (final entry in entries) jsonEncode(entry.toJson()),
      ]);
    }

    // A change that failed has told its caller; the next one still runs.
    return _last = _last.then((_) => run(), onError: (Object _) => run());
  }
}
// readme:end

// Stands in for the plugin's class of the same name: a read answers at
// once, a write completes a little later. The plugin shows a new value to
// reads right away; with [late] it shows only once the write has
// completed, as a storage without a copy in memory does.
class SharedPreferences {
  SharedPreferences({this.late = false});

  final bool late;
  final _values = <String, List<String>>{};

  // How many writes were asked for, and how many may still fail.
  var writes = 0;
  var failNext = 0;

  List<String>? getStringList(String key) {
    final value = _values[key];
    return value == null ? null : List.of(value);
  }

  Future<bool> setStringList(String key, List<String> value) async {
    writes++;
    final copy = List.of(value);
    final fails = failNext > 0;
    if (fails) failNext--;
    if (!late && !fails) _values[key] = copy;
    await Future<void>.delayed(const Duration(milliseconds: 1));
    if (fails) throw StateError('disk full');
    if (late) _values[key] = copy;
    return true;
  }
}

OutboxEntry entry(String id, {String note = ''}) => OutboxEntry(
  id: id,
  type: 't',
  payload: {'note': note},
  createdAt: DateTime.utc(2026, 12, 31),
);

void main() {
  test('the class in this file is the code block of the README', () {
    String between(String text, String from, String to) {
      final start = text.indexOf(from);
      expect(start, isNot(-1), reason: 'no "$from"');
      final end = text.indexOf(to, start + from.length);
      expect(end, isNot(-1), reason: 'no "$to" behind "$from"');
      return text.substring(start + from.length, end);
    }

    final readme = File('README.md').readAsStringSync();
    final section = readme.substring(readme.indexOf('### Your own store'));
    final shown = between(section, '```dart\n', '```');
    final here = between(
      File('test/readme_store_test.dart').readAsStringSync(),
      '// readme:begin\n',
      '// readme:end',
    );
    expect(shown, startsWith('final class PrefsOutboxStore'));
    expect(shown, here);
  });

  for (final late in [false, true]) {
    final kind = late
        ? 'a write shows when it has completed'
        : 'a write shows at once';

    group('store alone, $kind:', () {
      late SharedPreferences prefs;
      late PrefsOutboxStore store;

      setUp(() {
        prefs = SharedPreferences(late: late);
        store = PrefsOutboxStore(prefs);
      });

      Future<List<String>> ids() async => [
        for (final e in await store.loadAll()) e.id,
      ];

      test('entries come back in the order they were first saved', () async {
        await store.put(entry('a'));
        await store.put(entry('b'));
        await store.put(entry('c'));
        expect(await ids(), ['a', 'b', 'c']);
      });

      test('a known id is replaced and keeps its place', () async {
        await store.put(entry('a'));
        await store.put(entry('b'));
        await store.put(entry('a', note: 'new'));
        final entries = await store.loadAll();
        expect([for (final e in entries) e.id], ['a', 'b']);
        expect(entries.first.payload, {'note': 'new'});
      });

      test('removing an id that is not there changes nothing', () async {
        await store.put(entry('a'));
        await store.remove('x');
        expect(await ids(), ['a']);
      });

      test('three saves that are not awaited are all kept, in order', () async {
        await Future.wait([
          store.put(entry('a')),
          store.put(entry('b')),
          store.put(entry('c')),
        ]);
        expect(await ids(), ['a', 'b', 'c']);
        expect(prefs.writes, 3);
      });

      test('a save and a removal that overlap both count', () async {
        await store.put(entry('a'));
        await Future.wait([store.remove('a'), store.put(entry('b'))]);
        expect(await ids(), ['b']);
      });

      test('a change is in the list when its future has completed', () async {
        final saving = store.put(entry('a'));
        final removing = store.remove('a');
        await saving;
        expect(await ids(), ['a']);
        await removing;
        expect(await ids(), isEmpty);
      });

      test('a save that fails tells its caller, the next one runs', () async {
        await store.put(entry('a'));
        prefs.failNext = 1;
        final failing = store.put(entry('b'));
        final next = store.put(entry('c'));
        await expectLater(failing, throwsStateError);
        await next;
        expect(await ids(), ['a', 'c']);
      });
    });

    group('under an outbox, $kind:', () {
      late Outbox outbox;
      late List<String> requests;

      setUp(() {
        requests = [];
        outbox = Outbox(
          store: PrefsOutboxStore(SharedPreferences(late: late)),
          send: (entry) async {
            requests.add(entry.id);
            return const SendResult.done();
          },
        );
      });

      Future<List<String>> waiting() async => [
        for (final e in await outbox.pending()) e.id,
      ];

      test(
        'writes added without waiting for each other are all kept',
        () async {
          await Future.wait([
            outbox.add('t', {}, id: 'a'),
            outbox.add('t', {}, id: 'b'),
            outbox.add('t', {}, id: 'c', lane: 'other'),
          ]);
          expect(await waiting(), ['a', 'b', 'c']);
        },
      );

      // The app adds a write some microtasks into a flush, so its save
      // overlaps the flush at different points. With the example as it
      // was, some of these lost the write or brought back one that had
      // been sent.
      for (var after = 0; after < 16; after++) {
        test('a write added $after microtasks into a flush is kept, '
            'and nothing is sent twice', () async {
          await outbox.add('t', {}, id: 'a');
          await outbox.add('t', {}, id: 'b');

          final flushing = outbox.flush();
          for (var i = 0; i < after; i++) {
            await Future<void>.value();
          }
          final adding = outbox.add('t', {}, id: 'c', lane: 'other');
          final report = await flushing;
          await adding;

          // The flush sends what its first list showed.
          expect([for (final e in report.sent) e.id], ['a', 'b']);
          expect(await waiting(), ['c']);

          final second = await outbox.flush();
          expect([for (final e in second.sent) e.id], ['c']);
          expect(requests, ['a', 'b', 'c']);
          expect(await waiting(), isEmpty);
        });
      }
    });
  }
}

import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

// Merges two profile updates into one and leaves everything else alone.
Map<String, Object?>? mergeProfile(OutboxEntry waiting, OutboxEntry added) {
  if (waiting.type != 'profile.update') return null;
  if (added.type != 'profile.update') return null;
  return {...waiting.payload, ...added.payload};
}

// What the app does to the outbox while an `add` with a coalesce hook, or
// `dropExpired`, is waiting for the list of the store. The store here
// hands out the list as it was when the call began - what a database does
// that answers a read after a later write.
void main() {
  final start = DateTime.utc(2026, 12, 26, 9);
  final later = start.add(const Duration(minutes: 10));
  late DateTime now;
  late _LateListStore store;
  late Outbox outbox;

  setUp(() {
    now = start;
    store = _LateListStore(InMemoryOutboxStore());
    outbox = Outbox(
      store: store,
      send: (_) async => const SendResult.done(),
      coalesce: mergeProfile,
      now: () => now,
      random: Random(1),
    );
  });

  // Starts [call], lets [meanwhile] run while [call] waits for a list that
  // was read before, and returns what [call] answered.
  Future<T> readingLate<T>(
    Future<T> Function() call,
    Future<void> Function() meanwhile,
  ) async {
    final gate = store.holdNextList();
    final calling = call();
    await pumpEventQueue();
    await meanwhile();
    gate.complete();
    return calling;
  }

  Future<List<String>> waiting() async => [
    for (final entry in await outbox.pending())
      '${entry.id} ${entry.type} ${entry.lane} ${entry.payload}',
  ];

  group('an add that reads the list while the app', () {
    test('replaces the waiting write by its id merges into the new '
        'payload', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('profile.update', {'name': 'B'}, id: 'p'),
      );

      expect(added.id, 'p');
      expect(added.payload, {'name': 'B', 'city': 'X'});
      expect(await waiting(), ['p profile.update default {name: B, city: X}']);
    });

    test('replaces the waiting write by one of another type leaves that '
        'one as it is', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('profile.delete', const {}, id: 'p'),
      );

      expect(added.id, isNot('p'));
      expect(await waiting(), [
        'p profile.delete default {}',
        '${added.id} profile.update default {city: X}',
      ]);
    });

    test('moves the waiting write to another lane by its id does not move '
        'it back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add(
          'profile.update',
          {'name': 'B'},
          id: 'p',
          lane: 'other',
          expiresAt: later,
        ),
      );

      expect(added.id, isNot('p'));
      expect(await waiting(), [
        'p profile.update other {name: B}',
        '${added.id} profile.update default {city: X}',
      ]);
      expect((await outbox.pending(lane: 'other')).single.expiresAt, later);
    });

    test('takes the waiting write back does not bring it back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      late bool removed;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async => removed = await outbox.remove('p'),
      );

      expect(removed, isTrue);
      expect(added.id, isNot('p'));
      expect(added.payload, {'city': 'X'});
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('takes the lane back does not bring a write of it back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      late List<OutboxEntry> removed;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async => removed = await outbox.removeLane(OutboxEntry.defaultLane),
      );

      expect([for (final entry in removed) entry.id], ['p']);
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('takes every write back does not bring one back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      late List<OutboxEntry> removed;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async => removed = await outbox.removeAll(),
      );

      expect([for (final entry in removed) entry.id], ['p']);
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('has the old writes dropped does not bring one back', () async {
      await outbox.add(
        'profile.update',
        {'name': 'A'},
        id: 'p',
        expiresAt: later,
      );
      late List<DroppedEntry> dropped;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}, expiresAt: later),
        () async {
          now = later;
          dropped = await outbox.dropExpired();
        },
      );

      expect([for (final entry in dropped) entry.entry.id], ['p']);
      expect(added.id, isNot('p'));
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('adds a write of another type behind the waiting one goes behind '
        'that write', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('profile.delete', const {}, id: 'q'),
      );

      expect(await waiting(), [
        'p profile.update default {name: A}',
        'q profile.delete default {}',
        '${added.id} profile.update default {city: X}',
      ]);
    });

    test('adds to another lane still merges', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('order.create', {'n': 1}, id: 'o', lane: 'orders'),
      );

      expect(added.id, 'p');
      expect(await waiting(), [
        'p profile.update default {name: A, city: X}',
        'o order.create orders {n: 1}',
      ]);
    });

    test('does nothing merges as before, with one read of the '
        'store', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      final reads = store.reads;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async {},
      );

      expect(added.id, 'p');
      expect(store.reads - reads, 1);
      expect(await waiting(), ['p profile.update default {name: A, city: X}']);
    });
  });

  group('dropExpired that reads the list while the app', () {
    test('takes an old write back does not report it', () async {
      await outbox.add(
        'booking.late',
        {'minutes': 10},
        id: 'l',
        expiresAt: later,
      );
      now = later;
      late bool removed;

      final dropped = await readingLate(
        outbox.dropExpired,
        () async => removed = await outbox.remove('l'),
      );

      expect(removed, isTrue);
      expect(dropped, isEmpty);
      expect(await outbox.pending(), isEmpty);
    });

    test('takes every write back reports none of them', () async {
      await outbox.add(
        'booking.late',
        {'minutes': 10},
        id: 'l',
        expiresAt: later,
      );
      await outbox.add(
        'booking.note',
        {'text': 'x'},
        id: 'n',
        expiresAt: later,
      );
      now = later;
      late List<OutboxEntry> removed;

      final dropped = await readingLate(
        outbox.dropExpired,
        () async => removed = await outbox.removeAll(),
      );

      expect([for (final entry in removed) entry.id], ['l', 'n']);
      expect(dropped, isEmpty);
    });

    test('merges a write into an old one reports the merged '
        'payload', () async {
      await outbox.add(
        'profile.update',
        {'name': 'A'},
        id: 'p',
        expiresAt: later,
      );
      now = later;

      final dropped = await readingLate(
        outbox.dropExpired,
        () => outbox.add('profile.update', {'city': 'X'}, expiresAt: later),
      );

      expect(dropped.single.entry.payload, {'name': 'A', 'city': 'X'});
      expect(await outbox.pending(), isEmpty);
    });

    test('adds a write that is too old already drops that one as '
        'well', () async {
      await outbox.add(
        'profile.update',
        {'name': 'A'},
        id: 'p',
        expiresAt: later,
      );
      now = later;
      late OutboxEntry added;

      final dropped = await readingLate(
        outbox.dropExpired,
        () async => added = await outbox.add('booking.late', {
          'minutes': 10,
        }, expiresAt: later),
      );

      expect([for (final entry in dropped) entry.entry.id], ['p', added.id]);
      expect(await outbox.pending(), isEmpty);
    });

    test('takes another write back still reports the old one, '
        'once', () async {
      await outbox.add(
        'booking.late',
        {'minutes': 10},
        id: 'l',
        expiresAt: later,
      );
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      now = later;
      final events = <void>[];
      final listening = outbox.changes.listen(events.add);

      final dropped = await readingLate(
        outbox.dropExpired,
        () => outbox.remove('n'),
      );
      await pumpEventQueue();
      await listening.cancel();

      expect([for (final entry in dropped) entry.entry.id], ['l']);
      expect(dropped.single.expired, isTrue);
      // One for the write that was taken back, one for the dropped one.
      expect(events, hasLength(2));
      expect(await outbox.pending(), isEmpty);
    });
  });
}

/// A store that can hand out one list late: read when `loadAll` was
/// called, returned when the gate completes.
final class _LateListStore implements OutboxStore {
  _LateListStore(this._inner);

  final OutboxStore _inner;
  Completer<void>? _gate;

  /// How often `loadAll` was called.
  int reads = 0;

  /// The next `loadAll` waits for the returned completer; the ones after
  /// it answer at once.
  Completer<void> holdNextList() => _gate = Completer<void>();

  @override
  Future<List<OutboxEntry>> loadAll() async {
    reads++;
    final gate = _gate;
    _gate = null;
    final entries = await _inner.loadAll();
    await gate?.future;
    return entries;
  }

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) => _inner.remove(id);
}

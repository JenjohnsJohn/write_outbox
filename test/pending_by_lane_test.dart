import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  final start = DateTime.utc(2026, 12, 8, 9);
  late DateTime now;
  late InMemoryOutboxStore store;

  // Waits of exactly 2 s, 4 s, 8 s ... so the tests can name the instant.
  const backoff = Backoff(
    initial: Duration(seconds: 2),
    max: Duration(minutes: 1),
    jitter: 0,
  );

  Outbox outboxWith(FutureOr<SendResult> Function(OutboxEntry entry) send) =>
      Outbox(
        store: store,
        send: (entry) async => send(entry),
        backoff: backoff,
        now: () => now,
        random: Random(1),
      );

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
  });

  List<String> ids(List<OutboxEntry> entries) => [
    for (final entry in entries) entry.id,
  ];

  group('pending(lane:)', () {
    test('has the writes of that lane only, oldest first', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('booking.create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('booking.create', const {}, id: 'x', lane: 'b:2');
      await outbox.add('booking.note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('profile.update', const {}, id: 'y');

      expect(ids(await outbox.pending(lane: 'b:1')), ['a1', 'a2']);
      expect(ids(await outbox.pending(lane: 'b:2')), ['x']);
      expect(ids(await outbox.pending()), ['a1', 'x', 'a2', 'y']);
    });

    test(
      'is empty for a lane without writes and for an empty outbox',
      () async {
        final outbox = outboxWith((_) => const SendResult.done());
        expect(await outbox.pending(lane: 'b:1'), isEmpty);

        await outbox.add('booking.create', const {}, id: 'a', lane: 'b:1');
        expect(await outbox.pending(lane: 'b:2'), isEmpty);
      },
    );

    test('matches the whole lane name, not its beginning', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('booking.create', const {}, id: 'a', lane: 'b:1');
      await outbox.add('booking.create', const {}, id: 'b', lane: 'b:12');

      expect(ids(await outbox.pending(lane: 'b:1')), ['a']);
      expect(await outbox.pending(lane: 'b:'), isEmpty);
    });

    test('finds writes without a lane under the default lane', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', const {}, id: 'y');
      await outbox.add('booking.create', const {}, id: 'a', lane: 'b:1');

      expect(ids(await outbox.pending(lane: OutboxEntry.defaultLane)), ['y']);
    });

    test('shows a write as it is after a failed attempt', () async {
      final outbox = outboxWith((_) => const SendResult.retry('offline'));
      await outbox.add('booking.create', const {'n': 1}, id: 'a', lane: 'b:1');
      await outbox.flush();

      final entry = (await outbox.pending(lane: 'b:1')).single;
      expect(entry.attempts, 1);
      expect(entry.lastError, 'offline');
      expect(entry.payload, {'n': 1});
    });

    test('no longer has a write that was delivered or taken back', () async {
      final outbox = outboxWith(
        (entry) => entry.id == 'a1'
            ? const SendResult.done()
            : const SendResult.retry(),
      );
      await outbox.add('booking.create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('booking.note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('booking.note', const {}, id: 'a3', lane: 'b:1');

      await outbox.flush();
      expect(ids(await outbox.pending(lane: 'b:1')), ['a2', 'a3']);

      await outbox.remove('a2');
      expect(ids(await outbox.pending(lane: 'b:1')), ['a3']);
    });
  });

  group('pendingByLane', () {
    test('counts the writes of each lane', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('booking.create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('booking.create', const {}, id: 'x', lane: 'b:2');
      await outbox.add('booking.note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('profile.update', const {}, id: 'y');
      await outbox.add('booking.note', const {}, id: 'a3', lane: 'b:1');

      expect(await outbox.pendingByLane(), {
        'b:1': 3,
        'b:2': 1,
        OutboxEntry.defaultLane: 1,
      });
    });

    test('lists the lanes in the order of their oldest write', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('t', const {}, id: '1', lane: 'late');
      await outbox.add('t', const {}, id: '2', lane: 'early');
      await outbox.add('t', const {}, id: '3', lane: 'late');
      // Replacing a write keeps its place, so 'late' stays in front.
      await outbox.add('t', const {'n': 2}, id: '1', lane: 'late');

      expect((await outbox.pendingByLane()).keys, ['late', 'early']);
    });

    test('is empty for an empty outbox', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      expect(await outbox.pendingByLane(), isEmpty);
    });

    test('has no key for a lane whose writes are gone', () async {
      final outbox = outboxWith(
        (entry) => entry.lane == 'b:1'
            ? const SendResult.done()
            : const SendResult.retry(),
      );
      await outbox.add('booking.create', const {}, id: 'a', lane: 'b:1');
      await outbox.add('booking.create', const {}, id: 'x1', lane: 'b:2');
      await outbox.add('booking.note', const {}, id: 'x2', lane: 'b:2');
      await outbox.add('booking.create', const {}, id: 'z', lane: 'b:3');

      await outbox.flush();
      await outbox.removeLane('b:3');

      final counts = await outbox.pendingByLane();
      expect(counts, {'b:2': 2});
      expect(counts.containsKey('b:1'), isFalse);
    });

    test('adds up to the number of waiting writes', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      for (var i = 0; i < 7; i++) {
        await outbox.add('t', const {}, lane: 'lane:${i % 3}');
      }
      await outbox.flush();

      final counts = await outbox.pendingByLane();
      expect(counts, {'lane:0': 3, 'lane:1': 2, 'lane:2': 2});
      expect(
        counts.values.reduce((a, b) => a + b),
        (await outbox.pending()).length,
      );
    });

    test('can be read in a changes listener', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      final seen = <Map<String, int>>[];
      outbox.changes.listen((_) async {
        seen.add(await outbox.pendingByLane());
      });

      await outbox.add('t', const {}, id: 'a', lane: 'b:1');
      await outbox.add('t', const {}, id: 'b', lane: 'b:1');
      await pumpEventQueue();
      expect(seen, [
        {'b:1': 2},
        {'b:1': 2},
      ]);

      await outbox.flush();
      await pumpEventQueue();
      // Two more events, one per delivered write. The listeners read the
      // store when they run, which is after the flush here.
      expect(seen, hasLength(4));
      expect(seen.last, isEmpty);
    });
  });

  group('nextDue(lane:)', () {
    test('is the time of that lane, not of the outbox', () async {
      final outbox = outboxWith(
        (entry) => entry.lane == 'b:1'
            ? const SendResult.retry()
            : const SendResult.retryAfter(Duration(seconds: 30)),
      );
      await outbox.add('t', const {}, id: 'a', lane: 'b:1');
      await outbox.add('t', const {}, id: 'x', lane: 'b:2');
      await outbox.flush();

      expect(
        await outbox.nextDue(lane: 'b:1'),
        start.add(const Duration(seconds: 2)),
      );
      expect(
        await outbox.nextDue(lane: 'b:2'),
        start.add(const Duration(seconds: 30)),
      );
      expect(await outbox.nextDue(), start.add(const Duration(seconds: 2)));
    });

    test('is now for a lane whose oldest write was never tried', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('t', const {}, id: 'a', lane: 'b:1');
      now = start.add(const Duration(minutes: 5));

      expect(await outbox.nextDue(lane: 'b:1'), now);
    });

    test('goes by the oldest write of the lane', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('t', const {}, id: 'a1', lane: 'b:1');
      await outbox.flush(); // a1 waits 2 s.
      // a2 was never tried and would be due now, but it waits behind a1.
      await outbox.add('t', const {}, id: 'a2', lane: 'b:1');

      expect(
        await outbox.nextDue(lane: 'b:1'),
        start.add(const Duration(seconds: 2)),
      );
    });

    test('is null for a lane without writes', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      expect(await outbox.nextDue(lane: 'b:1'), isNull);

      await outbox.add('t', const {}, id: 'x', lane: 'b:2');
      expect(await outbox.nextDue(lane: 'b:1'), isNull);
      expect(await outbox.nextDue(lane: 'b:2'), start);
    });
  });
}

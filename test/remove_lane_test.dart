import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  final start = DateTime.utc(2026, 12, 8, 9);
  late DateTime now;
  late InMemoryOutboxStore store;
  late List<String> requests;

  // Waits of exactly 2 s, 4 s, 8 s ... so the tests can name the instant.
  const backoff = Backoff(
    initial: Duration(seconds: 2),
    max: Duration(minutes: 1),
    jitter: 0,
  );

  Outbox outboxWith(
    FutureOr<SendResult> Function(OutboxEntry entry) send, {
    OutboxCoalescer? coalesce,
  }) => Outbox(
    store: store,
    send: (entry) async {
      requests.add(entry.id);
      return send(entry);
    },
    coalesce: coalesce,
    backoff: backoff,
    now: () => now,
    random: Random(1),
  );

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
    requests = [];
  });

  Future<List<String>> pendingIds(Outbox outbox) async => [
    for (final entry in await outbox.pending()) entry.id,
  ];

  test('takes every write of the lane and leaves the others', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('booking.create', const {}, id: 'a1', lane: 'b:1');
    await outbox.add('booking.create', const {}, id: 'x', lane: 'b:2');
    await outbox.add('booking.note', const {}, id: 'a2', lane: 'b:1');
    await outbox.add('profile.update', const {}, id: 'y');

    final removed = await outbox.removeLane('b:1');

    expect([for (final entry in removed) entry.id], ['a1', 'a2']);
    expect(await pendingIds(outbox), ['x', 'y']);
    final report = await outbox.flush();
    expect(requests, ['x', 'y']);
    expect(report.isDrained, isTrue);
  });

  test('returns the writes as the outbox held them', () async {
    final outbox = outboxWith((_) => const SendResult.retry('offline'));
    await outbox.add('booking.create', const {'n': 1}, id: 'a', lane: 'b:1');
    await outbox.flush(); // One failed attempt.

    final removed = await outbox.removeLane('b:1');

    expect(removed.single.payload, {'n': 1});
    expect(removed.single.attempts, 1);
    expect(removed.single.lastError, 'offline');
  });

  test('returns nothing for a lane without writes', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('booking.create', const {}, id: 'a', lane: 'b:1');
    var events = 0;
    outbox.changes.listen((_) => events++);

    expect(await outbox.removeLane('b:2'), isEmpty);

    await pumpEventQueue();
    expect(events, 0);
    expect(await pendingIds(outbox), ['a']);
  });

  test('takes the default lane when asked for it', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('profile.update', const {}, id: 'p');
    await outbox.add('booking.create', const {}, id: 'a', lane: 'b:1');

    final removed = await outbox.removeLane(OutboxEntry.defaultLane);

    expect(removed.single.id, 'p');
    expect(await pendingIds(outbox), ['a']);
  });

  test(
    'a lane that was waiting after a failure no longer has a due time',
    () async {
      final outbox = outboxWith((_) => const SendResult.retry('offline'));
      await outbox.add('booking.create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('booking.note', const {}, id: 'a2', lane: 'b:1');
      await outbox.flush(); // 'a1' waits until start + 2 s.

      await outbox.removeLane('b:1');

      expect(await outbox.nextDue(), isNull);
    },
  );

  test('changes fires once for each write that was taken', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('t', const {}, id: 'a1', lane: 'b:1');
    await outbox.add('t', const {}, id: 'a2', lane: 'b:1');
    await outbox.add('t', const {}, id: 'x', lane: 'b:2');
    await pumpEventQueue();
    var events = 0;
    outbox.changes.listen((_) => events++);

    await outbox.removeLane('b:1');

    await pumpEventQueue();
    expect(events, 2);
  });

  test('a write added afterwards starts the lane again', () async {
    final outbox = outboxWith(
      (_) => const SendResult.done(),
      coalesce: (waiting, added) => {...waiting.payload, ...added.payload},
    );
    await outbox.add('booking.update', const {'note': 'old'}, lane: 'b:1');
    await outbox.removeLane('b:1');

    final entry = await outbox.add('booking.update', const {
      'time': '10:00',
    }, lane: 'b:1');

    expect(entry.payload, {'time': '10:00'});
    expect((await outbox.pending()).single.id, entry.id);
  });

  group('while a write of the lane is being sent', () {
    // 'first' and 'second' are in lane b:1, 'other' in b:2. The lane is
    // taken back while the request for 'first' is on its way, and that
    // request is then answered with [result].
    Future<(Outbox, List<OutboxEntry>, FlushReport)> removeDuringSend(
      SendResult result,
    ) async {
      final answer = Completer<SendResult>();
      final onItsWay = Completer<void>();
      final outbox = outboxWith((entry) {
        if (entry.id != 'first') return const SendResult.done();
        onItsWay.complete();
        return answer.future;
      });
      await outbox.add('booking.create', const {}, id: 'first', lane: 'b:1');
      await outbox.add('booking.note', const {}, id: 'second', lane: 'b:1');
      await outbox.add('booking.create', const {}, id: 'other', lane: 'b:2');

      final flush = outbox.flush();
      await onItsWay.future;
      final removed = await outbox.removeLane('b:1');
      answer.complete(result);
      return (outbox, removed, await flush);
    }

    test('lists the write on its way and the one behind it', () async {
      final (_, removed, _) = await removeDuringSend(const SendResult.done());

      expect([for (final entry in removed) entry.id], ['first', 'second']);
    });

    test('the request that got through is reported as sent, the write '
        'behind it is never sent', () async {
      final (outbox, _, report) = await removeDuringSend(
        const SendResult.done(),
      );

      expect([for (final entry in report.sent) entry.id], ['first', 'other']);
      expect(requests, ['first', 'other']);
      expect(report.isDrained, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('a failed request is not kept and not tried again', () async {
      final (outbox, _, report) = await removeDuringSend(
        const SendResult.retry('offline'),
      );

      expect(report.failed, isEmpty);
      expect([for (final entry in report.sent) entry.id], ['other']);
      expect(await outbox.pending(), isEmpty);
      now = start.add(const Duration(minutes: 5));
      await outbox.flush();
      expect(requests, ['first', 'other']);
    });
  });

  test('a write replaced while the lane is taken is returned as it was '
      'removed', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('t', const {'v': 1}, id: 'a1', lane: 'b:1');
    await outbox.add('t', const {'v': 1}, id: 'a2', lane: 'b:1');

    final removing = outbox.removeLane('b:1');
    await outbox.add('t', const {'v': 2}, id: 'a2', lane: 'b:1');
    final removed = await removing;

    expect(removed.last.payload, {'v': 2});
    expect(await outbox.pending(), isEmpty);
  });
}

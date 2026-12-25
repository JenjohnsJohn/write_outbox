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

  Outbox outboxWith(FutureOr<SendResult> Function(OutboxEntry entry) send) =>
      Outbox(
        store: store,
        send: (entry) async {
          requests.add(entry.type);
          return send(entry);
        },
        backoff: backoff,
        now: () => now,
        random: Random(1),
      );

  SendResult accept(OutboxEntry _) => const SendResult.done();

  Future<List<String>> typesIn(Outbox outbox) async => [
    for (final entry in await outbox.pending()) entry.type,
  ];

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
    requests = [];
  });

  group('flush(lane:)', () {
    test('sends the writes of that lane, in order, and no others', () async {
      final outbox = outboxWith(accept);
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('b1', {}, lane: 'b');
      await outbox.add('a2', {}, lane: 'a');
      await outbox.add('plain', {});

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a1', 'a2']);
      expect([for (final entry in report.sent) entry.type], ['a1', 'a2']);
      expect(await typesIn(outbox), ['b1', 'plain']);
    });

    test('counts every write of the outbox in waiting', () async {
      final outbox = outboxWith(accept);
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('b1', {}, lane: 'b');
      await outbox.add('b2', {}, lane: 'b');

      final report = await outbox.flush(lane: 'a');

      expect(report.waiting, 2);
      expect(report.isDrained, isFalse);
      expect(await outbox.pending(lane: 'a'), isEmpty);
    });

    test('is drained when the lane held all there was', () async {
      final outbox = outboxWith(accept);
      await outbox.add('a1', {}, lane: 'a');

      final report = await outbox.flush(lane: 'a');

      expect(report.isDrained, isTrue);
    });

    test('makes no request for a lane without writes', () async {
      final outbox = outboxWith(accept);
      await outbox.add('b1', {}, lane: 'b');

      final report = await outbox.flush(lane: 'a');

      expect(requests, isEmpty);
      expect(report.sent, isEmpty);
      expect(report.dropped, isEmpty);
      expect(report.failed, isEmpty);
      expect(report.waiting, 1);
      expect(report.outOfTime, isFalse);
      expect(report.unreachable, isFalse);
    });

    test('takes the lane of writes that were added without one', () async {
      final outbox = outboxWith(accept);
      await outbox.add('plain', {});
      await outbox.add('a1', {}, lane: 'a');

      await outbox.flush(lane: OutboxEntry.defaultLane);

      expect(requests, ['plain']);
      expect(await typesIn(outbox), ['a1']);
    });

    test('compares the lane exactly', () async {
      final outbox = outboxWith(accept);
      await outbox.add('long', {}, lane: 'booking:42');
      await outbox.add('upper', {}, lane: 'A');

      await outbox.flush(lane: 'booking:4');
      await outbox.flush(lane: 'a');

      expect(requests, isEmpty);
    });

    test('a lane name with a colon and spaces works', () async {
      final outbox = outboxWith(accept);
      await outbox.add('x', {}, lane: 'booking: 42 / draft');
      await outbox.add('y', {}, lane: 'booking: 42');

      await outbox.flush(lane: 'booking: 42 / draft');

      expect(requests, ['x']);
    });

    test('does not fire changes for a lane without writes', () async {
      final outbox = outboxWith(accept);
      await outbox.add('b1', {}, lane: 'b');
      var events = 0;
      outbox.changes.listen((_) => events++);

      await outbox.flush(lane: 'a');
      await pumpEventQueue();

      expect(events, 0);
    });

    test('fires changes once for each write it sent', () async {
      final outbox = outboxWith(accept);
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('a2', {}, lane: 'a');
      await outbox.add('b1', {}, lane: 'b');
      await pumpEventQueue();
      var events = 0;
      outbox.changes.listen((_) => events++);

      await outbox.flush(lane: 'a');
      await pumpEventQueue();

      expect(events, 2);
    });
  });

  group('flush(lane:) and a failed attempt', () {
    test('keeps the write and the ones behind it', () async {
      final outbox = outboxWith((_) => const SendResult.retry('503'));
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('a2', {}, lane: 'a');

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a1']);
      expect(report.failed.single.type, 'a1');
      expect(report.failed.single.attempts, 1);
      expect(await typesIn(outbox), ['a1', 'a2']);
      expect(
        await outbox.nextDue(lane: 'a'),
        start.add(const Duration(seconds: 2)),
      );
    });

    test('leaves the lane alone while its waiting time runs', () async {
      var down = true;
      final outbox = outboxWith(
        (_) => down ? const SendResult.retry() : const SendResult.done(),
      );
      await outbox.add('a1', {}, lane: 'a');
      await outbox.flush(lane: 'a');
      down = false;
      now = start.add(const Duration(seconds: 1));

      final early = await outbox.flush(lane: 'a');

      expect(requests, ['a1']);
      expect(early.sent, isEmpty);
      expect(early.failed, isEmpty);

      now = start.add(const Duration(seconds: 2));
      final onTime = await outbox.flush(lane: 'a');

      expect(requests, ['a1', 'a1']);
      expect(onTime.sent.single.type, 'a1');
    });

    test('with retryNow skips the waiting time of that lane only', () async {
      var down = true;
      final outbox = outboxWith(
        (_) => down ? const SendResult.retry() : const SendResult.done(),
      );
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('b1', {}, lane: 'b');
      await outbox.flush();
      down = false;
      requests.clear();

      final report = await outbox.flush(lane: 'a', retryNow: true);

      expect(requests, ['a1']);
      expect(report.sent.single.type, 'a1');
      final left = (await outbox.pending()).single;
      expect(left.type, 'b1');
      expect(left.attempts, 1);
      expect(left.nextAttemptAt, start.add(const Duration(seconds: 2)));
    });

    test('a failure in another lane does not hold the lane back', () async {
      final outbox = outboxWith(
        (entry) => entry.lane == 'b'
            ? const SendResult.retry()
            : const SendResult.done(),
      );
      await outbox.add('b1', {}, lane: 'b');
      await outbox.add('a1', {}, lane: 'a');
      await outbox.flush();
      await outbox.add('a2', {}, lane: 'a');
      requests.clear();

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a2']);
      expect(report.sent.single.type, 'a2');
    });

    test('drops a write that failed for the last time', () async {
      final outbox = Outbox(
        store: store,
        send: (_) async => const SendResult.retry('500'),
        backoff: backoff,
        maxAttempts: 1,
        now: () => now,
      );
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('b1', {}, lane: 'b');

      final report = await outbox.flush(lane: 'a');

      expect(report.dropped.single.entry.type, 'a1');
      expect(report.dropped.single.expired, isFalse);
      expect(await typesIn(outbox), ['b1']);
    });
  });

  group('flush(lane:) and writes that are too old', () {
    test('removes the ones of the lane without a request', () async {
      final outbox = outboxWith(accept);
      await outbox.add(
        'a-late',
        {},
        lane: 'a',
        expiresAt: start.add(const Duration(minutes: 1)),
      );
      await outbox.add('a1', {}, lane: 'a');
      now = start.add(const Duration(minutes: 1));

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a1']);
      expect(report.dropped.single.entry.type, 'a-late');
      expect(report.dropped.single.expired, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('keeps the ones of other lanes', () async {
      final outbox = outboxWith(accept);
      await outbox.add(
        'b-late',
        {},
        lane: 'b',
        expiresAt: start.add(const Duration(minutes: 1)),
      );
      await outbox.add('a1', {}, lane: 'a');
      now = start.add(const Duration(minutes: 1));

      final report = await outbox.flush(lane: 'a');

      expect(report.dropped, isEmpty);
      expect(await typesIn(outbox), ['b-late']);

      // The flush of everything, or dropExpired, takes it out.
      final all = await outbox.flush();
      expect(all.dropped.single.entry.type, 'b-late');
      expect(requests, ['a1']);
    });

    test('removes one behind a write that waits in the lane', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add(
        'a-late',
        {},
        lane: 'a',
        expiresAt: start.add(const Duration(seconds: 1)),
      );
      await outbox.flush(lane: 'a');
      now = start.add(const Duration(seconds: 1));
      requests.clear();

      final report = await outbox.flush(lane: 'a');

      expect(requests, isEmpty);
      expect(report.dropped.single.entry.type, 'a-late');
      expect(await typesIn(outbox), ['a1']);
    });
  });

  group('flush(lane:) with the other options and answers', () {
    test('a budget stops the lane and says so', () async {
      final outbox = outboxWith((_) {
        now = now.add(const Duration(seconds: 10));
        return const SendResult.done();
      });
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('a2', {}, lane: 'a');
      await outbox.add('a3', {}, lane: 'a');

      final report = await outbox.flush(
        lane: 'a',
        budget: const Duration(seconds: 15),
      );

      expect(requests, ['a1', 'a2']);
      expect(report.outOfTime, isTrue);
      expect(await typesIn(outbox), ['a3']);
    });

    test('a used-up budget is not reported for other lanes', () async {
      final outbox = outboxWith(accept);
      await outbox.add('b1', {}, lane: 'b');

      final report = await outbox.flush(lane: 'a', budget: Duration.zero);

      expect(requests, isEmpty);
      expect(report.outOfTime, isFalse);
    });

    test('unreachable ends it and changes nothing', () async {
      final outbox = outboxWith((_) => const SendResult.unreachable('offline'));
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('a2', {}, lane: 'a');

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a1']);
      expect(report.unreachable, isTrue);
      expect(report.unreachableReason, 'offline');
      final left = await outbox.pending();
      expect([for (final entry in left) entry.attempts], [0, 0]);
    });

    test('a discarded write does not hold back the next one', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'a1'
            ? const SendResult.discard('422')
            : const SendResult.done(),
      );
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('a2', {}, lane: 'a');

      final report = await outbox.flush(lane: 'a');

      expect(report.dropped.single.reason, '422');
      expect(report.sent.single.type, 'a2');
    });
  });

  group('flush(lane:) while the app goes on', () {
    test('a running flush of everything is returned as it is', () async {
      final gate = Completer<void>();
      final outbox = outboxWith((_) async {
        await gate.future;
        return const SendResult.done();
      });
      await outbox.add('b1', {}, lane: 'b');
      await outbox.add('a1', {}, lane: 'a');

      final all = outbox.flush();
      final one = outbox.flush(lane: 'a');
      expect(identical(all, one), isTrue);
      gate.complete();
      final report = await one;

      expect(requests, ['b1', 'a1']);
      expect(report.sent, hasLength(2));
    });

    test('a running flush of a lane is returned to a flush of all', () async {
      final gate = Completer<void>();
      final outbox = outboxWith((_) async {
        await gate.future;
        return const SendResult.done();
      });
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('b1', {}, lane: 'b');

      final one = outbox.flush(lane: 'a');
      final all = outbox.flush();
      expect(identical(one, all), isTrue);
      gate.complete();
      final report = await all;

      expect(requests, ['a1']);
      expect(report.waiting, 1);

      // Awaited and called again, as the documentation says.
      final again = await outbox.flush();
      expect(again.sent.single.type, 'b1');
    });

    test('a write added to the lane during the flush waits', () async {
      late Outbox outbox;
      var added = false;
      outbox = outboxWith((_) async {
        if (!added) {
          added = true;
          await outbox.add('a2', {}, lane: 'a');
        }
        return const SendResult.done();
      });
      await outbox.add('a1', {}, lane: 'a');

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a1']);
      expect(report.waiting, 1);
      expect(await typesIn(outbox), ['a2']);
    });

    test('a write moved to another lane by its id is not sent', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type == 'a1') {
          // The app replaces the next write of the lane and files it
          // under another one while this request is on its way.
          await outbox.add('moved', {}, id: 'second', lane: 'b');
        }
        return const SendResult.done();
      });
      await outbox.add('a1', {}, lane: 'a');
      await outbox.add('a2', {}, id: 'second', lane: 'a');

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a1']);
      expect(report.sent.single.type, 'a1');
      final left = (await outbox.pending()).single;
      expect(left.type, 'moved');
      expect(left.lane, 'b');
    });

    test('a write taken back during its request is gone', () async {
      late Outbox outbox;
      late String id;
      outbox = outboxWith((_) async {
        await outbox.remove(id);
        return const SendResult.retry();
      });
      id = (await outbox.add('a1', {}, lane: 'a')).id;
      await outbox.add('a2', {}, lane: 'a');

      final report = await outbox.flush(lane: 'a');

      expect(requests, ['a1', 'a2']);
      expect(report.failed.single.type, 'a2');
      expect(await typesIn(outbox), ['a2']);
    });
  });
}

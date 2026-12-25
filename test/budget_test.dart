import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

/// A store whose first [loadAll] takes some of the test's time.
final class _SlowToLoad implements OutboxStore {
  _SlowToLoad(this._inner, this._spend);

  final OutboxStore _inner;
  final void Function() _spend;
  var _loads = 0;

  @override
  Future<List<OutboxEntry>> loadAll() {
    if (_loads++ == 0) _spend();
    return _inner.loadAll();
  }

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) => _inner.remove(id);
}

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
    OutboxStore? on,
  }) => Outbox(
    store: on ?? store,
    send: (entry) async {
      requests.add(entry.type);
      return send(entry);
    },
    backoff: backoff,
    now: () => now,
    random: Random(1),
  );

  // Every request takes ten seconds and is accepted.
  SendResult tenSeconds(OutboxEntry _) {
    now = now.add(const Duration(seconds: 10));
    return const SendResult.done();
  }

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
    requests = [];
  });

  group('a flush without a budget', () {
    test('sends everything, however long it takes', () async {
      final outbox = outboxWith((_) {
        now = now.add(const Duration(hours: 1));
        return const SendResult.done();
      });
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final report = await outbox.flush();

      expect(requests, ['a', 'b']);
      expect(report.outOfTime, isFalse);
      expect(report.isDrained, isTrue);
    });

    test('a report is not out of time unless it says so', () {
      const report = FlushReport(sent: [], dropped: [], waiting: 0);

      expect(report.outOfTime, isFalse);
      expect('$report', isNot(contains('out of time')));
    });
  });

  group('a flush with a budget that is enough', () {
    test('sends everything and is not out of time', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');
      await outbox.add('c', const {}, lane: 'z');

      final report = await outbox.flush(budget: const Duration(seconds: 21));

      expect(requests, ['a', 'b', 'c']);
      expect(report.sent, hasLength(3));
      expect(report.outOfTime, isFalse);
      expect(report.isDrained, isTrue);
    });

    test('is not out of time when the last request ran over it', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {});

      final report = await outbox.flush(budget: const Duration(seconds: 1));

      expect(report.sent, hasLength(1));
      expect(report.outOfTime, isFalse);
    });

    test('is not out of time when nothing waits', () async {
      final outbox = outboxWith(tenSeconds);

      final report = await outbox.flush(budget: Duration.zero);

      expect(report.outOfTime, isFalse);
      expect(report.waiting, 0);
    });
  });

  group('a flush whose budget is used up', () {
    test('starts no further request', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');
      await outbox.add('c', const {}, lane: 'z');

      final report = await outbox.flush(budget: const Duration(seconds: 15));

      expect(requests, ['a', 'b']);
      expect([for (final entry in report.sent) entry.type], ['a', 'b']);
      expect(report.outOfTime, isTrue);
      expect(report.waiting, 1);
      expect(report.isDrained, isFalse);
    });

    test('leaves the unsent write exactly as it was', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      final added = await outbox.add('b', const {'n': 1}, lane: 'y');

      final report = await outbox.flush(budget: const Duration(seconds: 5));

      final kept = (await outbox.pending()).single;
      expect(kept.id, added.id);
      expect(kept.payload, {'n': 1});
      expect(kept.attempts, 0);
      expect(kept.nextAttemptAt, isNull);
      expect(kept.lastError, isNull);
      expect(report.failed, isEmpty);
      expect(report.dropped, isEmpty);
    });

    test('does not start a request at the very moment it ends', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final report = await outbox.flush(budget: const Duration(seconds: 10));

      expect(requests, ['a']);
      expect(report.outOfTime, isTrue);
    });

    test('starts one a microsecond before it ends', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final report = await outbox.flush(
        budget: const Duration(seconds: 10, microseconds: 1),
      );

      expect(requests, ['a', 'b']);
      expect(report.outOfTime, isFalse);
    });

    test('does not end a request that is on its way', () async {
      final outbox = outboxWith((_) {
        now = now.add(const Duration(minutes: 5));
        return const SendResult.done();
      });
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final report = await outbox.flush(budget: const Duration(seconds: 5));

      expect([for (final entry in report.sent) entry.type], ['a']);
      expect(report.outOfTime, isTrue);
      expect((await outbox.pending()).single.type, 'b');
    });

    test('counts the time the store took to list the writes', () async {
      final slow = _SlowToLoad(
        store,
        () => now = now.add(const Duration(seconds: 5)),
      );
      final outbox = outboxWith(tenSeconds, on: slow);
      await outbox.add('a', const {});

      final report = await outbox.flush(budget: const Duration(seconds: 5));

      expect(requests, isEmpty);
      expect(report.outOfTime, isTrue);
    });

    test('keeps the order of a lane for the next flush', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a1', const {}, lane: 'a');
      await outbox.add('a2', const {}, lane: 'a');
      await outbox.add('b1', const {}, lane: 'b');

      final first = await outbox.flush(budget: const Duration(seconds: 5));
      expect(requests, ['a1']);
      expect(first.outOfTime, isTrue);
      expect(first.waiting, 2);

      final second = await outbox.flush();
      expect(requests, ['a1', 'a2', 'b1']);
      expect(second.outOfTime, isFalse);
      expect(second.isDrained, isTrue);
    });

    test('leaves the write due, so nextDue says now', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      await outbox.flush(budget: const Duration(seconds: 5));

      expect(await outbox.nextDue(), now);
      expect(await outbox.nextDue(lane: 'y'), now);
    });

    test('does not fire changes for the writes it left', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');
      await pumpEventQueue();
      var events = 0;
      outbox.changes.listen((_) => events++);

      await outbox.flush(budget: const Duration(seconds: 5));
      await pumpEventQueue();

      expect(events, 1);
    });

    test('says so in toString', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final report = await outbox.flush(budget: const Duration(seconds: 5));

      expect(
        '$report',
        'FlushReport(sent: 1, dropped: 0, failed: 0, waiting: 1, out of time)',
      );
    });
  });

  group('a budget of zero or less', () {
    test('makes no request and is out of time', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {});

      final report = await outbox.flush(budget: Duration.zero);

      expect(requests, isEmpty);
      expect(report.outOfTime, isTrue);
      expect(report.sent, isEmpty);
      expect(report.waiting, 1);
    });

    test('a negative one is the same', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {});

      final report = await outbox.flush(budget: const Duration(seconds: -3));

      expect(requests, isEmpty);
      expect(report.outOfTime, isTrue);
    });
  });

  group('writes that were not due anyway', () {
    test('do not make a flush out of time', () async {
      var answer = const SendResult.retry('HTTP 503');
      final outbox = outboxWith((_) => answer);
      await outbox.add('a', const {});
      await outbox.flush();
      answer = const SendResult.done();
      requests.clear();

      final report = await outbox.flush(budget: Duration.zero);

      expect(requests, isEmpty);
      expect(report.outOfTime, isFalse);
      expect(report.waiting, 1);
    });

    test('are out of time with retryNow, which makes them due', () async {
      var answer = const SendResult.retry('HTTP 503');
      final outbox = outboxWith((_) => answer);
      await outbox.add('a', const {});
      await outbox.flush();
      final before = (await outbox.pending()).single;
      answer = const SendResult.done();
      requests.clear();

      final report = await outbox.flush(retryNow: true, budget: Duration.zero);

      final after = (await outbox.pending()).single;
      expect(requests, isEmpty);
      expect(report.outOfTime, isTrue);
      expect(after.attempts, before.attempts);
      expect(after.nextAttemptAt, before.nextAttemptAt);
      expect(after.lastError, 'HTTP 503');
    });

    test('behind an unsent write of their lane count once', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a1', const {}, lane: 'a');
      await outbox.add('a2', const {}, lane: 'a');

      final report = await outbox.flush(budget: Duration.zero);

      expect(requests, isEmpty);
      expect(report.outOfTime, isTrue);
      expect(report.waiting, 2);
    });
  });

  group('attempts inside the budget', () {
    test('that fail are counted as usual', () async {
      final outbox = outboxWith((entry) {
        now = now.add(const Duration(seconds: 10));
        return const SendResult.retry('HTTP 500');
      });
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final report = await outbox.flush(budget: const Duration(seconds: 5));

      final [a, b] = await outbox.pending();
      expect(report.failed.single.type, 'a');
      expect(report.outOfTime, isTrue);
      expect(a.attempts, 1);
      expect(a.nextAttemptAt, now.add(const Duration(seconds: 2)));
      expect(b.attempts, 0);
      expect(b.nextAttemptAt, isNull);
    });

    test(
      'with retryNow, waiting writes are tried until it is used up',
      () async {
        var answer = const SendResult.retry('HTTP 503');
        final outbox = outboxWith((_) {
          now = now.add(const Duration(seconds: 10));
          return answer;
        });
        await outbox.add('a', const {}, lane: 'x');
        await outbox.add('b', const {}, lane: 'y');
        await outbox.flush();
        answer = const SendResult.done();
        requests.clear();

        final report = await outbox.flush(
          retryNow: true,
          budget: const Duration(seconds: 5),
        );

        expect(requests, ['a']);
        expect(report.outOfTime, isTrue);
        expect((await outbox.pending()).single.attempts, 1);
      },
    );
  });

  group('writes that are too old', () {
    test('are removed after the budget is used up', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');
      await outbox.add(
        'old',
        const {},
        lane: 'z',
        expiresAt: start.add(const Duration(seconds: 1)),
      );

      final report = await outbox.flush(budget: const Duration(seconds: 5));

      expect(requests, ['a']);
      expect(report.outOfTime, isTrue);
      expect(report.dropped.single.entry.type, 'old');
      expect(report.dropped.single.expired, isTrue);
      expect((await outbox.pending()).single.type, 'b');
    });

    test('are removed behind an unsent write of their lane', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add(
        'old',
        const {},
        lane: 'x',
        expiresAt: start.subtract(const Duration(seconds: 1)),
      );

      final report = await outbox.flush(budget: Duration.zero);

      expect(requests, isEmpty);
      expect(report.outOfTime, isTrue);
      expect(report.dropped.single.entry.type, 'old');
      expect((await outbox.pending()).single.type, 'a');
    });

    test('alone do not make a flush out of time', () async {
      final outbox = outboxWith(tenSeconds);
      await outbox.add('old', const {}, expiresAt: start);

      final report = await outbox.flush(budget: Duration.zero);

      expect(report.outOfTime, isFalse);
      expect(report.dropped, hasLength(1));
      expect(report.isDrained, isTrue);
    });
  });

  group('a budget and an unreachable backend', () {
    test('the flush that ends as unreachable is not out of time', () async {
      final outbox = outboxWith((_) => const SendResult.unreachable('offline'));
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final report = await outbox.flush(budget: const Duration(seconds: 30));

      expect(requests, ['a']);
      expect(report.unreachable, isTrue);
      expect(report.outOfTime, isFalse);
    });
  });

  group('a flush that is already running', () {
    test('is returned as it was started, without the budget', () async {
      final gate = Completer<void>();
      final outbox = outboxWith((entry) async {
        if (entry.type == 'a') await gate.future;
        return const SendResult.done();
      });
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final running = outbox.flush();
      final second = outbox.flush(budget: Duration.zero);
      expect(second, same(running));
      gate.complete();
      final report = await second;

      expect(requests, ['a', 'b']);
      expect(report.outOfTime, isFalse);
    });

    test('keeps its budget when a later call has none', () async {
      final gate = Completer<void>();
      final outbox = outboxWith((entry) async {
        await gate.future;
        now = now.add(const Duration(seconds: 10));
        return const SendResult.done();
      });
      await outbox.add('a', const {}, lane: 'x');
      await outbox.add('b', const {}, lane: 'y');

      final running = outbox.flush(budget: const Duration(seconds: 5));
      final second = outbox.flush();
      gate.complete();
      final report = await second;

      expect(await running, same(report));
      expect(requests, ['a']);
      expect(report.outOfTime, isTrue);
    });
  });
}

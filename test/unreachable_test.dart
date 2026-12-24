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

  Outbox outboxWith(
    FutureOr<SendResult> Function(OutboxEntry entry) send, {
    int maxAttempts = 8,
    OutboxCoalescer? coalesce,
  }) => Outbox(
    store: store,
    send: (entry) async => send(entry),
    coalesce: coalesce,
    backoff: backoff,
    maxAttempts: maxAttempts,
    now: () => now,
    random: Random(1),
  );

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
  });

  group('SendResult.unreachable', () {
    test('is a SendUnreachable with the reason', () {
      const result = SendResult.unreachable('no route to host');

      expect(result, isA<SendUnreachable>());
      expect((result as SendUnreachable).reason, 'no route to host');
    });

    test('needs no reason', () {
      const result = SendResult.unreachable();

      expect((result as SendUnreachable).reason, isNull);
    });
  });

  group('a write whose request did not reach the backend', () {
    test('stays exactly as it was', () async {
      final outbox = outboxWith((_) => const SendResult.unreachable('offline'));
      final added = await outbox.add('a', const {'n': 1}, lane: 'x');

      await outbox.flush();

      final kept = (await outbox.pending()).single;
      expect(kept.id, added.id);
      expect(kept.payload, {'n': 1});
      expect(kept.attempts, 0);
      expect(kept.nextAttemptAt, isNull);
      expect(kept.lastError, isNull);
    });

    test('keeps the attempts, time and error of earlier failures', () async {
      var answer = const SendResult.retry('HTTP 503');
      final outbox = outboxWith((_) => answer);
      await outbox.add('a', const {});
      await outbox.flush();
      final before = (await outbox.pending()).single;

      answer = const SendResult.unreachable('offline');
      final report = await outbox.flush(retryNow: true);

      final after = (await outbox.pending()).single;
      expect(report.unreachable, isTrue);
      expect(after.attempts, 1);
      expect(after.nextAttemptAt, before.nextAttemptAt);
      expect(after.lastError, 'HTTP 503');
    });

    test('is not counted towards maxAttempts', () async {
      var answer = const SendResult.unreachable();
      final outbox = outboxWith((_) => answer, maxAttempts: 2);
      await outbox.add('a', const {});

      for (var i = 0; i < 20; i++) {
        final report = await outbox.flush();
        expect(report.dropped, isEmpty);
      }
      expect((await outbox.pending()).single.attempts, 0);

      // A real failure still counts from where it was.
      answer = const SendResult.retry('HTTP 500');
      final first = await outbox.flush();
      expect(first.failed.single.attempts, 1);
      final second = await outbox.flush(retryNow: true);
      expect(second.dropped.single.reason, contains('2 attempts'));
    });

    test('is due as before, so the next flush sends it', () async {
      var online = false;
      final outbox = outboxWith(
        (_) => online
            ? const SendResult.done()
            : const SendResult.unreachable('offline'),
      );
      await outbox.add('a', const {});

      await outbox.flush();
      expect(await outbox.nextDue(), start);

      online = true;
      final report = await outbox.flush();
      expect(report.sent, hasLength(1));
      expect(report.unreachable, isFalse);
      expect(report.isDrained, isTrue);
    });

    test('does not fire changes', () async {
      final outbox = outboxWith((_) => const SendResult.unreachable());
      await outbox.add('a', const {});
      await pumpEventQueue();
      var events = 0;
      outbox.changes.listen((_) => events++);

      await outbox.flush();
      await pumpEventQueue();

      expect(events, 0);
    });

    test('can still be merged into', () async {
      var online = false;
      final seen = <Map<String, Object?>>[];
      final outbox = outboxWith((entry) {
        if (!online) return const SendResult.unreachable();
        seen.add(entry.payload);
        return const SendResult.done();
      }, coalesce: (waiting, added) => {...waiting.payload, ...added.payload});
      await outbox.add('profile', const {'name': 'Jen'}, lane: 'profile');
      await outbox.flush();

      await outbox.add('profile', const {'language': 'en'}, lane: 'profile');
      expect(await outbox.pending(), hasLength(1));

      online = true;
      await outbox.flush();
      expect(seen, [
        {'name': 'Jen', 'language': 'en'},
      ]);
    });
  });

  group('a flush that cannot reach the backend', () {
    test('ends there and does not try the other lanes', () async {
      final tried = <String>[];
      final outbox = outboxWith((entry) {
        tried.add(entry.type);
        return const SendResult.unreachable('offline');
      });
      await outbox.add('a', const {}, lane: 'one');
      await outbox.add('b', const {}, lane: 'two');
      await outbox.add('c', const {}, lane: 'three');

      final report = await outbox.flush();

      expect(tried, ['a']);
      expect(report.unreachable, isTrue);
      expect(report.unreachableReason, 'offline');
      expect(report.sent, isEmpty);
      expect(report.dropped, isEmpty);
      expect(report.failed, isEmpty);
      expect(report.waiting, 3);
      expect(report.isDrained, isFalse);
    });

    test('reports what it did before it stopped', () async {
      final outbox = outboxWith(
        (entry) => switch (entry.type) {
          'ok' => const SendResult.done(),
          'bad' => const SendResult.discard('refused'),
          'busy' => const SendResult.retry('HTTP 503'),
          _ => const SendResult.unreachable(),
        },
      );
      await outbox.add('ok', const {}, lane: 'one');
      await outbox.add('bad', const {}, lane: 'two');
      await outbox.add('busy', const {}, lane: 'three');
      await outbox.add('gone', const {}, lane: 'four');
      await outbox.add('ok', const {}, lane: 'five');

      final report = await outbox.flush();

      expect(report.sent.single.lane, 'one');
      expect(report.dropped.single.entry.lane, 'two');
      expect(report.failed.single.lane, 'three');
      expect(report.unreachable, isTrue);
      expect(report.unreachableReason, isNull);
      expect(report.waiting, 3);
      expect(
        [for (final e in await outbox.pending()) e.lane],
        ['three', 'four', 'five'],
      );
    });

    test('is named by toString', () async {
      final outbox = outboxWith((_) => const SendResult.unreachable());
      await outbox.add('a', const {});

      expect(
        '${await outbox.flush()}',
        'FlushReport(sent: 0, dropped: 0, failed: 0, waiting: 1, unreachable)',
      );
    });

    test('lets the next flush start from the beginning', () async {
      final tried = <String>[];
      var online = false;
      final outbox = outboxWith((entry) {
        tried.add(entry.type);
        return online
            ? const SendResult.done()
            : const SendResult.unreachable();
      });
      await outbox.add('a', const {}, lane: 'one');
      await outbox.add('b', const {}, lane: 'one');
      await outbox.add('c', const {}, lane: 'two');
      await outbox.flush();

      online = true;
      final report = await outbox.flush();

      expect(tried, ['a', 'a', 'b', 'c']);
      expect(report.sent, hasLength(3));
    });
  });

  group('a flush that can reach the backend', () {
    test('says so', () async {
      final outbox = outboxWith((_) => const SendResult.retry('HTTP 500'));
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(report.unreachable, isFalse);
      expect(report.unreachableReason, isNull);
      expect(
        '$report',
        'FlushReport(sent: 0, dropped: 0, failed: 1, waiting: 1)',
      );
    });

    test('a report made by hand is not unreachable', () {
      const report = FlushReport(sent: [], dropped: [], waiting: 0);

      expect(report.unreachable, isFalse);
      expect(report.unreachableReason, isNull);
    });
  });

  group('while the request that does not get through is on its way', () {
    test('a replaced write stays in its new version', () async {
      final gate = Completer<void>();
      final tried = <String>[];
      final outbox = outboxWith((entry) async {
        tried.add(entry.type);
        await gate.future;
        return const SendResult.unreachable();
      });
      await outbox.add('a', const {'v': 1}, id: 'w');
      await outbox.add('b', const {}, lane: 'other');

      final flushing = outbox.flush();
      await pumpEventQueue();
      await outbox.add('a', const {'v': 2}, id: 'w');
      gate.complete();
      final report = await flushing;

      expect(report.unreachable, isTrue);
      expect(tried, ['a']);
      expect(report.waiting, 2);
      final kept = (await outbox.pending()).firstWhere((e) => e.id == 'w');
      expect(kept.payload, {'v': 2});
      expect(kept.attempts, 0);
    });

    test('a write that was taken back is gone', () async {
      final gate = Completer<void>();
      final tried = <String>[];
      final outbox = outboxWith((entry) async {
        tried.add(entry.type);
        await gate.future;
        return const SendResult.unreachable();
      });
      await outbox.add('a', const {}, id: 'w');
      await outbox.add('b', const {}, lane: 'other');

      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(await outbox.remove('w'), isTrue);
      gate.complete();
      final report = await flushing;

      expect(report.unreachable, isTrue);
      expect(tried, ['a']);
      expect(report.sent, isEmpty);
      expect(report.dropped, isEmpty);
      expect([for (final e in await outbox.pending()) e.type], ['b']);
    });

    test('the write can be merged into while the flush counts', () async {
      final slow = _HeldStore();
      final outbox = Outbox(
        store: slow,
        send: (_) async {
          // The next read of the store is the one the flush ends with.
          slow.holdNextLoad = Completer<void>();
          return const SendResult.unreachable();
        },
        coalesce: (waiting, added) => {...waiting.payload, ...added.payload},
        now: () => now,
        random: Random(1),
      );
      await outbox.add('profile', const {'name': 'Jen'}, lane: 'profile');

      final flushing = outbox.flush();
      await pumpEventQueue();
      final held = slow.holdNextLoad!;
      await outbox.add('profile', const {'language': 'en'}, lane: 'profile');
      held.complete();
      final report = await flushing;

      expect(report.waiting, 1);
      expect((await outbox.pending()).single.payload, {
        'name': 'Jen',
        'language': 'en',
      });
    });

    test('a write added afterwards is not treated as being sent', () async {
      var online = false;
      final seen = <Map<String, Object?>>[];
      final outbox = outboxWith((entry) {
        if (!online) return const SendResult.unreachable();
        seen.add(entry.payload);
        return const SendResult.done();
      });
      await outbox.add('a', const {'v': 1}, id: 'w');
      await outbox.flush();

      // Replacing after the flush: the next flush sends the new version
      // and removes it, as for any write that is not on its way.
      await outbox.add('a', const {'v': 2}, id: 'w');
      online = true;
      final report = await outbox.flush();

      expect(seen, [
        {'v': 2},
      ]);
      expect(report.isDrained, isTrue);
    });
  });
}

/// A store whose next `loadAll` waits until the test lets it go on.
final class _HeldStore implements OutboxStore {
  final InMemoryOutboxStore _inner = InMemoryOutboxStore();

  Completer<void>? holdNextLoad;

  @override
  Future<List<OutboxEntry>> loadAll() async {
    final hold = holdNextLoad;
    if (hold != null && !hold.isCompleted && !_taken) {
      _taken = true;
      await hold.future;
      _taken = false;
      holdNextLoad = null;
    }
    return _inner.loadAll();
  }

  bool _taken = false;

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) => _inner.remove(id);
}

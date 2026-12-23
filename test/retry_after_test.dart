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
    Backoff backoff = backoff,
  }) => Outbox(
    store: store,
    send: (entry) async => send(entry),
    backoff: backoff,
    maxAttempts: maxAttempts,
    now: () => now,
    random: Random(1),
  );

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
  });

  group('SendResult.retryAfter', () {
    test('is a SendRetry with the time and the reason', () {
      const result = SendResult.retryAfter(Duration(seconds: 30), 'HTTP 429');

      expect(result, isA<SendRetry>());
      const retry = result as SendRetry;
      expect(retry.after, const Duration(seconds: 30));
      expect(retry.reason, 'HTTP 429');
    });

    test('needs no reason', () {
      const result = SendResult.retryAfter(Duration(seconds: 30));

      expect((result as SendRetry).reason, isNull);
    });

    test('a plain retry names no time', () {
      const result = SendResult.retry('HTTP 503');

      expect((result as SendRetry).after, isNull);
    });
  });

  group('a write the backend asked to wait for', () {
    test('waits that long when it is longer than the backoff', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 30), 'HTTP 429'),
      );
      await outbox.add('a', const {});

      final report = await outbox.flush();

      final failed = report.failed.single;
      expect(failed.nextAttemptAt, start.add(const Duration(seconds: 30)));
      expect(failed.attempts, 1);
      expect(failed.lastError, 'HTTP 429');
      expect(
        (await outbox.pending()).single.nextAttemptAt,
        failed.nextAttemptAt,
      );
      expect(await outbox.nextDue(), start.add(const Duration(seconds: 30)));
    });

    test('is left alone until the time is over, then sent', () async {
      var calls = 0;
      final outbox = outboxWith(
        (_) => ++calls == 1
            ? const SendResult.retryAfter(Duration(seconds: 30))
            : const SendResult.done(),
      );
      await outbox.add('a', const {});
      await outbox.flush();

      // The backoff alone would allow an attempt after 2 seconds.
      now = start.add(const Duration(seconds: 29));
      final early = await outbox.flush();
      expect(calls, 1);
      expect(early.failed, isEmpty);
      expect(early.waiting, 1);

      now = start.add(const Duration(seconds: 30));
      final onTime = await outbox.flush();
      expect(calls, 2);
      expect(onTime.sent, hasLength(1));
      expect(onTime.isDrained, isTrue);
    });

    test('waits the backoff when that is longer', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 1)),
      );
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(
        report.failed.single.nextAttemptAt,
        start.add(const Duration(seconds: 2)),
      );
    });

    test('waits the backoff when the backoff has grown past it', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 5)),
      );
      await outbox.add('a', const {});

      // Backoff 2 s, 4 s: the 5 seconds of the backend are longer.
      await outbox.flush();
      now = now.add(const Duration(seconds: 5));
      final second = await outbox.flush();
      expect(
        second.failed.single.nextAttemptAt,
        now.add(const Duration(seconds: 5)),
      );

      // Backoff 8 s: now the backoff is longer.
      now = now.add(const Duration(seconds: 5));
      final third = await outbox.flush();
      expect(third.failed.single.attempts, 3);
      expect(
        third.failed.single.nextAttemptAt,
        now.add(const Duration(seconds: 8)),
      );
    });

    test('may wait longer than Backoff.max', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(minutes: 10)),
      );
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(
        report.failed.single.nextAttemptAt,
        start.add(const Duration(minutes: 10)),
      );
    });

    test('a time of zero or less is a plain retry', () async {
      for (final wait in const [Duration.zero, Duration(seconds: -5)]) {
        now = start;
        store = InMemoryOutboxStore();
        final outbox = outboxWith((_) => SendResult.retryAfter(wait));
        await outbox.add('a', const {});

        final report = await outbox.flush();

        expect(
          report.failed.single.nextAttemptAt,
          start.add(const Duration(seconds: 2)),
          reason: '$wait',
        );
      }
    });

    test('is not moved by jitter', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 30)),
        backoff: const Backoff(
          initial: Duration(seconds: 2),
          max: Duration(minutes: 1),
          jitter: 1,
        ),
      );
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(
        report.failed.single.nextAttemptAt,
        start.add(const Duration(seconds: 30)),
      );
    });

    test('holds back its lane and no other', () async {
      final sent = <String>[];
      final outbox = outboxWith((entry) {
        if (entry.type == 'limited') {
          return const SendResult.retryAfter(Duration(seconds: 30));
        }
        sent.add(entry.type);
        return const SendResult.done();
      });
      await outbox.add('limited', const {}, lane: 'x');
      await outbox.add('behind', const {}, lane: 'x');
      await outbox.add('other', const {}, lane: 'y');

      final report = await outbox.flush();

      expect(sent, ['other']);
      expect(report.failed.single.type, 'limited');
      expect(report.waiting, 2);
    });

    test('counts as a failed attempt and is dropped after the last', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 30), 'HTTP 429'),
        maxAttempts: 2,
      );
      await outbox.add('a', const {});

      await outbox.flush();
      now = start.add(const Duration(seconds: 30));
      final report = await outbox.flush();

      expect(report.failed, isEmpty);
      expect(
        report.dropped.single.reason,
        'Gave up after 2 attempts: HTTP 429',
      );
      expect(await outbox.pending(), isEmpty);
    });

    test('is tried before its time by flush(retryNow: true)', () async {
      var calls = 0;
      final outbox = outboxWith(
        (_) => ++calls == 1
            ? const SendResult.retryAfter(Duration(seconds: 30))
            : const SendResult.done(),
      );
      await outbox.add('a', const {});
      await outbox.flush();

      now = start.add(const Duration(seconds: 1));
      final report = await outbox.flush(retryNow: true);

      expect(calls, 2);
      expect(report.sent, hasLength(1));
    });

    test('fires changes once for the attempt', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 30)),
      );
      await outbox.add('a', const {});
      var events = 0;
      final subscription = outbox.changes.listen((_) => events++);

      await outbox.flush();
      await Future<void>.delayed(Duration.zero);

      expect(events, 1);
      await subscription.cancel();
    });

    test('keeps the time in a file store format (JSON)', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 30)),
      );
      await outbox.add('a', const {});
      await outbox.flush();

      final saved = (await outbox.pending()).single;
      final restored = OutboxEntry.fromJson(saved.toJson());

      expect(restored.nextAttemptAt, start.add(const Duration(seconds: 30)));
    });

    test('a write replaced during the request is due at once', () async {
      late Outbox outbox;
      var calls = 0;
      outbox = outboxWith((entry) async {
        if (++calls == 1) {
          await outbox.add('a', const {'v': 2}, id: entry.id);
          return const SendResult.retryAfter(Duration(seconds: 30));
        }
        return const SendResult.done();
      });
      await outbox.add('a', const {'v': 1}, id: 'one');

      final first = await outbox.flush();
      expect(first.failed, isEmpty);
      expect((await outbox.pending()).single.nextAttemptAt, isNull);

      final second = await outbox.flush();
      expect(second.sent.single.payload, {'v': 2});
    });
  });
}

import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  final start = DateTime.utc(2026, 12, 8, 9);
  late DateTime now;
  late InMemoryOutboxStore store;

  // No waiting between attempts, so every flush tries again.
  const backoff = Backoff(initial: Duration.zero, jitter: 0);

  Outbox outboxWith(
    FutureOr<SendResult> Function(OutboxEntry entry) send, {
    int maxAttempts = 3,
  }) => Outbox(
    store: store,
    send: (entry) async => send(entry),
    backoff: backoff,
    maxAttempts: maxAttempts,
    now: () => now,
    random: Random(1),
  );

  // Flushes until the outbox has dropped something, at most [times] times.
  Future<FlushReport> flushUntilDropped(Outbox outbox, {int times = 10}) async {
    late FlushReport report;
    for (var i = 0; i < times; i++) {
      report = await outbox.flush();
      if (report.dropped.isNotEmpty) break;
    }
    return report;
  }

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
  });

  group('DroppedEntry', () {
    test('is not given up and has no last error unless told', () {
      final entry = OutboxEntry(
        id: 'a',
        type: 'note',
        payload: const {},
        createdAt: start,
      );

      final dropped = DroppedEntry(entry, 'refused');

      expect(dropped.gaveUp, isFalse);
      expect(dropped.lastError, isNull);
    });
  });

  group('a write whose last attempt failed', () {
    test('is dropped with gaveUp and the reason of that attempt', () async {
      var calls = 0;
      final outbox = outboxWith((_) => SendResult.retry('HTTP 50${++calls}'));
      await outbox.add('note', {'text': 'hi'}, id: 'a');

      final first = await outbox.flush();
      final second = await outbox.flush();
      final third = await outbox.flush();

      expect(first.dropped, isEmpty);
      expect(second.dropped, isEmpty);
      final dropped = third.dropped.single;
      expect(dropped.gaveUp, isTrue);
      expect(dropped.lastError, 'HTTP 503');
      expect(dropped.reason, 'Gave up after 3 attempts: HTTP 503');
      expect(dropped.expired, isFalse);
      expect(dropped.behind, isNull);
      expect(await outbox.pending(), isEmpty);
    });

    test('has the entry as it was before that attempt', () async {
      var calls = 0;
      final outbox = outboxWith((_) => SendResult.retry('HTTP 50${++calls}'));
      await outbox.add('note', {'text': 'hi'}, id: 'a');

      final report = await flushUntilDropped(outbox);

      final dropped = report.dropped.single;
      expect(dropped.entry.attempts, 2);
      expect(dropped.entry.lastError, 'HTTP 502');
      expect(dropped.lastError, 'HTTP 503');
    });

    test('has no last error when the sender gave no reason', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('note', {}, id: 'a');

      final report = await flushUntilDropped(outbox);

      final dropped = report.dropped.single;
      expect(dropped.gaveUp, isTrue);
      expect(dropped.lastError, isNull);
      expect(dropped.reason, 'Gave up after 3 attempts');
    });

    test('has the text of what the sender threw', () async {
      final outbox = outboxWith((_) => throw StateError('no route'));
      await outbox.add('note', {}, id: 'a');

      final report = await flushUntilDropped(outbox);

      final dropped = report.dropped.single;
      expect(dropped.gaveUp, isTrue);
      expect(dropped.lastError, 'Bad state: no route');
    });

    test('has the reason of a retryAfter', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(seconds: 30), 'HTTP 429'),
        maxAttempts: 1,
      );
      await outbox.add('note', {}, id: 'a');

      final report = await outbox.flush();

      final dropped = report.dropped.single;
      expect(dropped.gaveUp, isTrue);
      expect(dropped.lastError, 'HTTP 429');
    });

    test('is given up on the first attempt when that is the last', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retry('HTTP 500'),
        maxAttempts: 1,
      );
      await outbox.add('note', {}, id: 'a');

      final report = await outbox.flush();

      expect(report.dropped.single.gaveUp, isTrue);
      expect(report.dropped.single.entry.attempts, 0);
      expect(report.failed, isEmpty);
    });

    test('leaves the writes behind it, which are not given up', () async {
      final outbox = outboxWith(
        (entry) => entry.id == 'a'
            ? const SendResult.retry('HTTP 500')
            : const SendResult.done(),
        maxAttempts: 1,
      );
      await outbox.add('note', {}, id: 'a', lane: 'x');
      await outbox.add('note', {}, id: 'b', lane: 'x');

      final report = await outbox.flush();

      expect(report.dropped.single.entry.id, 'a');
      expect(report.dropped.single.gaveUp, isTrue);
      expect([for (final entry in report.sent) entry.id], ['b']);
    });

    test('can be added again and starts with no attempts', () async {
      var fail = true;
      final outbox = outboxWith(
        (_) =>
            fail ? const SendResult.retry('HTTP 500') : const SendResult.done(),
        maxAttempts: 2,
      );
      await outbox.add('note', {'text': 'hi'}, id: 'a');
      final dropped = (await flushUntilDropped(outbox)).dropped.single;

      final again = await outbox.add(dropped.entry.type, dropped.entry.payload);
      fail = false;
      final report = await outbox.flush();

      expect(again.attempts, 0);
      expect(again.id, isNot('a'));
      expect(report.sent.single.payload, {'text': 'hi'});
    });
  });

  group('a write that left for another reason is not given up:', () {
    test('one the sender refused', () async {
      final outbox = outboxWith((_) => const SendResult.discard('HTTP 422'));
      await outbox.add('note', {}, id: 'a');

      final dropped = (await outbox.flush()).dropped.single;

      expect(dropped.gaveUp, isFalse);
      expect(dropped.lastError, isNull);
    });

    test('one the sender refused on its last attempt', () async {
      var calls = 0;
      final outbox = outboxWith(
        (_) => ++calls < 3
            ? const SendResult.retry('HTTP 500')
            : const SendResult.discard('HTTP 422'),
      );
      await outbox.add('note', {}, id: 'a');

      final dropped = (await flushUntilDropped(outbox)).dropped.single;

      expect(calls, 3);
      expect(dropped.entry.attempts, 2);
      expect(dropped.gaveUp, isFalse);
      expect(dropped.lastError, isNull);
      expect(dropped.reason, 'HTTP 422');
    });

    test('one that was refused with its lane, and the one behind', () async {
      final outbox = outboxWith(
        (_) => const SendResult.discardLane('refused'),
        maxAttempts: 1,
      );
      await outbox.add('create', {}, id: 'a', lane: 'x');
      await outbox.add('note', {}, id: 'b', lane: 'x');

      final dropped = (await outbox.flush()).dropped;

      expect(dropped, hasLength(2));
      expect(dropped.every((entry) => !entry.gaveUp), isTrue);
      expect(dropped.every((entry) => entry.lastError == null), isTrue);
    });

    test('one that got too old, in a flush', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retry('HTTP 500'),
        maxAttempts: 1,
      );
      await outbox.add('late', {}, id: 'a', expiresAt: start);

      final dropped = (await outbox.flush()).dropped.single;

      expect(dropped.expired, isTrue);
      expect(dropped.gaveUp, isFalse);
      expect(dropped.lastError, isNull);
    });

    test('one that got too old after a failed attempt', () async {
      final outbox = outboxWith((_) => const SendResult.retry('HTTP 500'));
      await outbox.add(
        'late',
        {},
        id: 'a',
        expiresAt: start.add(const Duration(minutes: 1)),
      );
      await outbox.flush();
      now = start.add(const Duration(minutes: 2));

      final dropped = (await outbox.dropExpired()).single;

      expect(dropped.entry.lastError, 'HTTP 500');
      expect(dropped.expired, isTrue);
      expect(dropped.gaveUp, isFalse);
      expect(dropped.lastError, isNull);
    });
  });

  group('a write the app took back or replaced during its last attempt', () {
    test('is not reported when it was taken back', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future, maxAttempts: 1);
      await outbox.add('note', {}, id: 'a');

      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(await outbox.remove('a'), isTrue);
      answer.complete(const SendResult.retry('HTTP 500'));
      final report = await flushing;

      expect(report.dropped, isEmpty);
    });

    test('stays in its new version and is not given up', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future, maxAttempts: 1);
      await outbox.add('note', {'text': 'old'}, id: 'a');

      final flushing = outbox.flush();
      await pumpEventQueue();
      await outbox.add('note', {'text': 'new'}, id: 'a');
      answer.complete(const SendResult.retry('HTTP 500'));
      final report = await flushing;

      expect(report.dropped, isEmpty);
      expect((await outbox.pending()).single.payload, {'text': 'new'});
    });
  });
}

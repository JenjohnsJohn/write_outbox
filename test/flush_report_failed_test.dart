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

  group('FlushReport.failed', () {
    test('is empty when everything was delivered', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(report.failed, isEmpty);
      expect(report.sent, hasLength(1));
    });

    test('is empty when the outbox was empty', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      expect((await outbox.flush()).failed, isEmpty);
    });

    test('has the write as it was saved after the attempt', () async {
      final outbox = outboxWith((_) => const SendResult.retry('HTTP 503'));
      final added = await outbox.add('booking.create', {'id': 42});

      final report = await outbox.flush();

      final failed = report.failed.single;
      expect(failed.id, added.id);
      expect(failed.payload, {'id': 42});
      expect(failed.attempts, 1);
      expect(failed.lastError, 'HTTP 503');
      expect(failed.nextAttemptAt, start.add(const Duration(seconds: 2)));
      final saved = (await outbox.pending()).single;
      expect(saved.attempts, failed.attempts);
      expect(saved.nextAttemptAt, failed.nextAttemptAt);
    });

    test('has the error of a sender that throws', () async {
      final outbox = outboxWith((_) => throw StateError('no connection'));
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(report.failed.single.lastError, contains('no connection'));
    });

    test('has a failure without a reason', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(report.failed.single.lastError, isNull);
    });

    test('leaves out the writes behind a failed one in its lane', () async {
      final outbox = outboxWith((_) => const SendResult.retry('down'));
      final first = await outbox.add('a', const {}, lane: 'booking:1');
      await outbox.add('b', const {}, lane: 'booking:1');

      final report = await outbox.flush();

      expect(report.failed.map((entry) => entry.id), [first.id]);
      expect(report.waiting, 2);
    });

    test('has one write per lane, in the order they were tried', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'ok'
            ? const SendResult.done()
            : SendResult.retry('no ${entry.type}'),
      );
      await outbox.add('a', const {}, lane: 'one');
      await outbox.add('ok', const {}, lane: 'two');
      await outbox.add('b', const {}, lane: 'three');

      final report = await outbox.flush();

      expect(report.failed.map((entry) => entry.lastError), ['no a', 'no b']);
      expect(report.sent.single.type, 'ok');
    });

    test('leaves out a write that is not due yet', () async {
      final outbox = outboxWith((_) => const SendResult.retry('down'));
      await outbox.add('a', const {});
      await outbox.flush();

      final report = await outbox.flush();

      expect(report.failed, isEmpty);
      expect(report.waiting, 1);
    });

    test('has a write that retryNow tried again in vain', () async {
      final outbox = outboxWith((_) => const SendResult.retry('down'));
      await outbox.add('a', const {});
      await outbox.flush();

      final report = await outbox.flush(retryNow: true);

      final failed = report.failed.single;
      expect(failed.attempts, 2);
      expect(failed.nextAttemptAt, start.add(const Duration(seconds: 4)));
    });

    test(
      'leaves out a write that failed for the last time; it is dropped',
      () async {
        final outbox = outboxWith(
          (_) => const SendResult.retry('down'),
          maxAttempts: 1,
        );
        await outbox.add('a', const {});

        final report = await outbox.flush();

        expect(report.failed, isEmpty);
        expect(report.dropped, hasLength(1));
      },
    );

    test('leaves out a write the backend refused', () async {
      final outbox = outboxWith((_) => const SendResult.discard('invalid'));
      await outbox.add('a', const {});

      final report = await outbox.flush();

      expect(report.failed, isEmpty);
      expect(report.dropped.single.reason, 'invalid');
    });

    test('leaves out a write that was taken back during its request', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      final entry = await outbox.add('a', const {});

      final flush = outbox.flush();
      await pumpEventQueue();
      await outbox.remove(entry.id);
      answer.complete(const SendResult.retry('down'));
      final report = await flush;

      expect(report.failed, isEmpty);
      expect(report.waiting, 0);
    });

    test('leaves out a write that was replaced during its request', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      await outbox.add('a', {'v': 1}, id: 'same');

      final flush = outbox.flush();
      await pumpEventQueue();
      await outbox.add('a', {'v': 2}, id: 'same');
      answer.complete(const SendResult.retry('down'));
      final report = await flush;

      expect(report.failed, isEmpty);
      final kept = (await outbox.pending()).single;
      expect(kept.payload, {'v': 2});
      expect(kept.attempts, 0);
    });

    test('still has a write that was taken back after its attempt', () async {
      late Outbox outbox;
      String? firstId;
      outbox = outboxWith((entry) async {
        if (entry.type == 'second') await outbox.remove(firstId!);
        return const SendResult.retry('down');
      });
      firstId = (await outbox.add('first', const {}, lane: 'one')).id;
      await outbox.add('second', const {}, lane: 'two');

      final report = await outbox.flush();

      expect(report.failed.map((entry) => entry.type), ['first', 'second']);
      expect((await outbox.pending()).single.type, 'second');
      expect(report.waiting, 1);
    });
  });

  group('FlushReport', () {
    test('can be created without failed writes', () {
      const report = FlushReport(sent: [], dropped: [], waiting: 0);

      expect(report.failed, isEmpty);
      expect(report.isDrained, isTrue);
    });

    test('toString names the number of failed writes', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('a', const {});

      expect(
        '${await outbox.flush()}',
        'FlushReport(sent: 0, dropped: 0, failed: 1, waiting: 1)',
      );
    });
  });
}

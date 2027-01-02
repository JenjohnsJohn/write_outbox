import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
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
    OutboxStore? on,
  }) => Outbox(
    store: on ?? store,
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

  List<String> ids(Iterable<OutboxEntry> entries) => [
    for (final entry in entries) entry.id,
  ];

  test('takes every write of every lane, oldest first', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('booking.create', const {}, id: 'a1', lane: 'b:1');
    await outbox.add('booking.create', const {}, id: 'x', lane: 'b:2');
    await outbox.add('booking.note', const {}, id: 'a2', lane: 'b:1');
    await outbox.add('profile.update', const {}, id: 'y');

    final removed = await outbox.removeAll();

    expect(ids(removed), ['a1', 'x', 'a2', 'y']);
    expect(await outbox.pending(), isEmpty);
    expect(await outbox.pendingByLane(), isEmpty);
    expect(await outbox.nextDue(), isNull);
  });

  test('a flush afterwards makes no request', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('booking.create', const {}, id: 'a', lane: 'b:1');
    await outbox.add('profile.update', const {}, id: 'y');
    await outbox.removeAll();

    final report = await outbox.flush();

    expect(requests, isEmpty);
    expect(report.sent, isEmpty);
    expect(report.isDrained, isTrue);
  });

  test('returns the writes as the outbox held them', () async {
    final outbox = outboxWith((_) => const SendResult.retry('offline'));
    final expiresAt = start.add(const Duration(hours: 1));
    await outbox.add(
      'booking.late',
      const {'minutes': 10},
      id: 'a',
      lane: 'b:1',
      expiresAt: expiresAt,
    );
    await outbox.flush(); // One failed attempt.

    final removed = await outbox.removeAll();

    expect(removed.single.type, 'booking.late');
    expect(removed.single.payload, {'minutes': 10});
    expect(removed.single.lane, 'b:1');
    expect(removed.single.attempts, 1);
    expect(removed.single.lastError, 'offline');
    expect(removed.single.expiresAt, expiresAt);
  });

  test('takes writes that wait after a failed attempt and writes that '
      'are too old', () async {
    final outbox = outboxWith((_) => const SendResult.retry('offline'));
    await outbox.add('t', const {}, id: 'waits', lane: 'b:1');
    await outbox.add(
      't',
      const {},
      id: 'old',
      lane: 'b:2',
      expiresAt: start.add(const Duration(minutes: 1)),
    );
    await outbox.flush(); // Both wait until start + 2 s.
    now = start.add(const Duration(minutes: 5));

    final removed = await outbox.removeAll();

    expect(ids(removed), ['waits', 'old']);
    // Taken back, not dropped: no later call reports 'old' as expired.
    expect(await outbox.dropExpired(), isEmpty);
    expect((await outbox.flush()).dropped, isEmpty);
  });

  test('returns nothing for an empty outbox, and changes does not '
      'fire', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    var events = 0;
    outbox.changes.listen((_) => events++);

    expect(await outbox.removeAll(), isEmpty);

    await pumpEventQueue();
    expect(events, 0);
  });

  test('a second call returns nothing', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('t', const {}, id: 'a');
    expect(ids(await outbox.removeAll()), ['a']);

    expect(await outbox.removeAll(), isEmpty);
  });

  test('changes fires once for each write that was taken', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('t', const {}, id: 'a1', lane: 'b:1');
    await outbox.add('t', const {}, id: 'a2', lane: 'b:1');
    await outbox.add('t', const {}, id: 'x', lane: 'b:2');
    await pumpEventQueue();
    var events = 0;
    outbox.changes.listen((_) => events++);

    await outbox.removeAll();

    await pumpEventQueue();
    expect(events, 3);
  });

  test('works after close, without events', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('t', const {}, id: 'a');
    await outbox.close();

    expect(ids(await outbox.removeAll()), ['a']);
    expect(await outbox.pending(), isEmpty);
  });

  test('the outbox can be used again afterwards', () async {
    final outbox = outboxWith(
      (_) => const SendResult.done(),
      coalesce: (waiting, added) => {...waiting.payload, ...added.payload},
    );
    await outbox.add('profile.update', const {'name': 'old'});
    await outbox.removeAll();

    final entry = await outbox.add('profile.update', const {'city': 'Berlin'});

    // Nothing of the earlier write is merged into the new one.
    expect(entry.payload, {'city': 'Berlin'});
    final report = await outbox.flush();
    expect(ids(report.sent), [entry.id]);
    expect(requests, [entry.id]);
  });

  test('removeLane still takes one lane only', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('t', const {}, id: 'a', lane: 'b:1');
    await outbox.add('t', const {}, id: 'x', lane: 'b:2');
    await outbox.add('t', const {}, id: 'y');

    final removed = await outbox.removeLane('b:1');

    expect(ids(removed), ['a']);
    expect(ids(await outbox.pending()), ['x', 'y']);
  });

  group('while a write is being sent', () {
    // 'first' and 'second' are in lane b:1, 'other' in b:2. Everything is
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
      final removed = await outbox.removeAll();
      answer.complete(result);
      return (outbox, removed, await flush);
    }

    test('lists the write on its way and the ones behind it', () async {
      final (_, removed, _) = await removeDuringSend(const SendResult.done());

      expect(ids(removed), ['first', 'second', 'other']);
    });

    test('the request that got through is reported as sent, and the flush '
        'makes no request after it', () async {
      final (outbox, _, report) = await removeDuringSend(
        const SendResult.done(),
      );

      expect(ids(report.sent), ['first']);
      expect(requests, ['first']);
      expect(report.isDrained, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('a failed request is not kept and not tried again', () async {
      final (outbox, _, report) = await removeDuringSend(
        const SendResult.retry('offline'),
      );

      expect(report.failed, isEmpty);
      expect(report.sent, isEmpty);
      expect(await outbox.pending(), isEmpty);
      now = start.add(const Duration(minutes: 5));
      await outbox.flush();
      expect(requests, ['first']);
    });

    test('an unreachable backend does not bring the write back', () async {
      final (outbox, _, report) = await removeDuringSend(
        const SendResult.unreachable('no route'),
      );

      expect(report.unreachable, isTrue);
      expect(report.waiting, 0);
      expect(await outbox.pending(), isEmpty);
    });

    test('a discarded request is reported as dropped once', () async {
      final (outbox, _, report) = await removeDuringSend(
        const SendResult.discard('gone'),
      );

      expect([for (final drop in report.dropped) drop.entry.id], ['first']);
      expect(await outbox.pending(), isEmpty);
    });
  });

  test('a write replaced while everything is taken is returned as it was '
      'removed', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('t', const {'v': 1}, id: 'a1', lane: 'b:1');
    await outbox.add('t', const {'v': 1}, id: 'a2', lane: 'b:2');

    final removing = outbox.removeAll();
    await outbox.add('t', const {'v': 2}, id: 'a2', lane: 'b:3');
    final removed = await removing;

    expect(removed.last.payload, {'v': 2});
    expect(removed.last.lane, 'b:3');
    expect(await outbox.pending(), isEmpty);
  });

  group('with a file store', () {
    late Directory dir;
    late File file;

    setUp(() {
      dir = Directory.systemTemp.createTempSync('write_outbox_remove_all');
      file = File('${dir.path}/outbox.jsonl');
    });

    tearDown(() => dir.deleteSync(recursive: true));

    test('nothing is sent after a restart, and the file stays', () async {
      final before = outboxWith(
        (_) => const SendResult.done(),
        on: FileOutboxStore(file),
      );
      await before.add('t', const {}, id: 'a', lane: 'b:1');
      await before.add('t', const {}, id: 'b');

      expect(ids(await before.removeAll()), ['a', 'b']);

      expect(file.existsSync(), isTrue);
      final after = outboxWith(
        (_) => const SendResult.done(),
        on: FileOutboxStore(file),
      );
      expect(await after.pending(), isEmpty);
      await after.flush();
      expect(requests, isEmpty);
    });
  }, testOn: 'vm');
}

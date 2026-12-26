import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

// A store the tests can slow down and look into: [onLoadAll] runs each
// time a list has been read and before it is handed out, [onRemove] when
// a remove is asked for, and a put or a remove reaches the store only
// after [putTicks] / [removeTicks] turns of the event loop.
final class _SlowStore implements OutboxStore {
  final InMemoryOutboxStore _inner = InMemoryOutboxStore();
  void Function()? onLoadAll;
  void Function(String id)? onRemove;
  int putTicks = 0;
  int removeTicks = 0;

  @override
  Future<List<OutboxEntry>> loadAll() async {
    final entries = await _inner.loadAll();
    onLoadAll?.call();
    return entries;
  }

  @override
  Future<void> put(OutboxEntry entry) async {
    for (var i = 0; i < putTicks; i++) {
      await Future<void>.delayed(Duration.zero);
    }
    await _inner.put(entry);
  }

  @override
  Future<void> remove(String id) async {
    onRemove?.call(id);
    for (var i = 0; i < removeTicks; i++) {
      await Future<void>.delayed(Duration.zero);
    }
    await _inner.remove(id);
  }
}

void main() {
  final start = DateTime.utc(2026, 12, 8, 9);
  late DateTime now;
  late OutboxStore store;
  late List<String> requests;

  // Waits of exactly 2 s, 4 s, 8 s ... so the tests can name the instant.
  const backoff = Backoff(
    initial: Duration(seconds: 2),
    max: Duration(minutes: 1),
    jitter: 0,
  );

  const refused = SendResult.discardLane('refused');

  Outbox outboxWith(
    FutureOr<SendResult> Function(OutboxEntry entry) send, {
    int maxAttempts = 8,
    OutboxCoalescer? coalesce,
  }) => Outbox(
    store: store,
    send: (entry) async {
      requests.add(entry.id);
      return send(entry);
    },
    coalesce: coalesce,
    backoff: backoff,
    maxAttempts: maxAttempts,
    now: () => now,
    random: Random(1),
  );

  // Refuses the lane of every write whose type is `create`.
  SendResult refuseCreates(OutboxEntry entry) =>
      entry.type == 'create' ? refused : const SendResult.done();

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
    requests = [];
  });

  Future<List<String>> pendingIds(Outbox outbox) async => [
    for (final entry in await outbox.pending()) entry.id,
  ];

  List<String> ids(Iterable<DroppedEntry> dropped) => [
    for (final entry in dropped) entry.entry.id,
  ];

  group('SendResult.discardLane', () {
    test('is a SendDiscard for the lane, with the reason', () {
      const result = SendResult.discardLane('HTTP 422');

      expect(result, isA<SendDiscard>());
      expect((result as SendDiscard).reason, 'HTTP 422');
      expect(result.lane, isTrue);
    });

    test('SendResult.discard is not for the lane', () {
      const result = SendResult.discard('HTTP 422');

      expect((result as SendDiscard).lane, isFalse);
      expect(const SendDiscard('x').lane, isFalse);
      expect(const SendDiscard.lane('x').lane, isTrue);
    });
  });

  group('a write that takes its lane with it', () {
    test('is removed together with the writes behind it', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();

      expect(await outbox.pending(), isEmpty);
      expect(report.waiting, 0);
      expect(report.isDrained, isTrue);
      expect(report.sent, isEmpty);
      expect(report.failed, isEmpty);
    });

    test('gets the only request', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      await outbox.flush();
      await outbox.flush();

      expect(requests, ['a1']);
    });

    test('is reported first, the others behind it, oldest first', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {'n': 2}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {'n': 3}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a2', 'a3']);
      expect(
        [for (final d in report.dropped) d.reason],
        ['refused', 'refused', 'refused'],
      );
      expect([for (final d in report.dropped) d.behind], [null, 'a1', 'a1']);
      expect(
        [for (final d in report.dropped) d.expired],
        [false, false, false],
      );
      expect(report.dropped[1].entry.payload, {'n': 2});
      expect(report.dropped[2].entry.payload, {'n': 3});
    });

    test('alone in its lane is dropped like a discard', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1']);
      expect(report.dropped.single.behind, isNull);
      expect(await outbox.pending(), isEmpty);
    });

    test('leaves the other lanes alone, and they are sent', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('note', const {}, id: 'x1', lane: 'b:2');
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'x2', lane: 'b:2');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'y1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();

      expect(requests, ['x1', 'a1', 'x2', 'y1']);
      expect([for (final e in report.sent) e.id], ['x1', 'x2', 'y1']);
      expect(ids(report.dropped), ['a1', 'a2', 'a3']);
      expect(report.isDrained, isTrue);
    });

    test('fires changes once for each write that went', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');
      await outbox.add('note', const {}, id: 'x1', lane: 'b:2');
      await pumpEventQueue();
      var events = 0;
      final sub = outbox.changes.listen((_) => events++);

      await outbox.flush();
      await pumpEventQueue();

      // Three of the lane, one that was sent.
      expect(events, 4);
      await sub.cancel();
    });

    test('leaves nothing due and no lane behind', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      await outbox.flush();

      expect(await outbox.nextDue(), isNull);
      expect(await outbox.nextDue(lane: 'b:1'), isNull);
      expect(await outbox.pendingByLane(), isEmpty);
    });

    test('takes the default lane as well', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1');
      await outbox.add('note', const {}, id: 'a2');
      await outbox.add('note', const {}, id: 'x1', lane: 'other');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a2']);
      expect(report.dropped.last.behind, 'a1');
      expect([for (final e in report.sent) e.id], ['x1']);
    });
  });

  group('compared with SendResult.discard', () {
    test('a discard sends the writes behind it', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'create'
            ? const SendResult.discard('refused')
            : const SendResult.done(),
      );
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();

      expect(requests, ['a1', 'a2', 'a3']);
      expect(ids(report.dropped), ['a1']);
      expect(report.dropped.single.behind, isNull);
      expect([for (final e in report.sent) e.id], ['a2', 'a3']);
    });

    test('giving up after the last attempt keeps the lane', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'create'
            ? const SendResult.retry('HTTP 500')
            : const SendResult.done(),
        maxAttempts: 1,
      );
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();

      expect(requests, ['a1', 'a2']);
      expect(ids(report.dropped), ['a1']);
      expect(report.dropped.single.behind, isNull);
      expect([for (final e in report.sent) e.id], ['a2']);
    });

    test('a sender can give up for the lane itself', () async {
      final outbox = outboxWith(
        (entry) => entry.attempts + 1 >= 2
            ? SendResult.discardLane('gave up on ${entry.id}')
            : const SendResult.retry('HTTP 500'),
      );
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final first = await outbox.flush();
      now = now.add(const Duration(seconds: 2));
      final second = await outbox.flush();

      expect(ids(first.dropped), isEmpty);
      expect([for (final e in first.failed) e.id], ['a1']);
      expect(ids(second.dropped), ['a1', 'a2']);
      expect(second.dropped.last.reason, 'gave up on a1');
      expect(second.dropped.first.entry.attempts, 1);
      expect(requests, ['a1', 'a1']);
    });
  });

  group('writes that came or went while the request was on its way', () {
    test('a write added to the lane meanwhile goes as well', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type != 'create') return const SendResult.done();
        await outbox.add('note', const {'late': true}, id: 'a3', lane: 'b:1');
        return refused;
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a2', 'a3']);
      expect(report.dropped.last.entry.payload, {'late': true});
      expect(report.dropped.last.behind, 'a1');
      expect(requests, ['a1']);
      expect(await outbox.pending(), isEmpty);
    });

    test('a write added to another lane meanwhile stays', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type != 'create') return const SendResult.done();
        await outbox.add('note', const {}, id: 'x1', lane: 'b:2');
        return refused;
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1']);
      expect(await pendingIds(outbox), ['x1']);
      expect(report.waiting, 1);
    });

    test('a write behind that was taken back meanwhile is not '
        'reported', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type != 'create') return const SendResult.done();
        expect(await outbox.remove('a2'), isTrue);
        return refused;
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a3']);
    });

    test('a write behind that was replaced meanwhile is reported in its '
        'new version', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type != 'create') return const SendResult.done();
        await outbox.add('note', const {'v': 2}, id: 'a2', lane: 'b:1');
        return refused;
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {'v': 1}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a2']);
      expect(report.dropped.last.entry.payload, {'v': 2});
    });

    test('a write behind that was moved to another lane by its id '
        'meanwhile stays and is sent', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type != 'create') return const SendResult.done();
        await outbox.add('note', const {}, id: 'a2', lane: 'b:2');
        return refused;
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a3']);
      expect([for (final e in report.sent) e.id], ['a2']);
      expect(report.sent.single.lane, 'b:2');
    });

    test('the write itself was taken back meanwhile: the lane still '
        'goes', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type != 'create') return const SendResult.done();
        expect(await outbox.remove('a1'), isTrue);
        return refused;
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a2']);
      expect(report.dropped.last.behind, 'a1');
      expect(requests, ['a1']);
      expect(await outbox.pending(), isEmpty);
    });

    test('the write itself was replaced meanwhile: the answer was for '
        'the old version and nothing goes', () async {
      late Outbox outbox;
      var first = true;
      outbox = outboxWith((entry) async {
        if (entry.type != 'create') return const SendResult.done();
        if (!first) return const SendResult.done();
        first = false;
        await outbox.add('create', const {'v': 2}, id: 'a1', lane: 'b:1');
        return refused;
      });
      await outbox.add('create', const {'v': 1}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();

      expect(report.dropped, isEmpty);
      expect(await pendingIds(outbox), ['a1', 'a2']);
      expect(requests, ['a1']);

      final next = await outbox.flush();
      expect([for (final e in next.sent) e.id], ['a1', 'a2']);
      expect(next.sent.first.payload, {'v': 2});
    });
  });

  group('after the lane is gone', () {
    test('a write added to the lane is a new write and is sent', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.flush();

      await outbox.add('note', const {}, id: 'a4', lane: 'b:1');
      final report = await outbox.flush();

      expect([for (final e in report.sent) e.id], ['a4']);
      expect(report.dropped, isEmpty);
      expect(requests, ['a1', 'a4']);
    });

    test('a coalescing add does not join a write that went', () async {
      final outbox = outboxWith(
        refuseCreates,
        coalesce: (waiting, added) => {...waiting.payload, ...added.payload},
      );
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {'a': 1}, id: 'a2', lane: 'b:1');
      await outbox.flush();

      final added = await outbox.add('note', const {'b': 2}, lane: 'b:1');

      expect(added.id, isNot('a2'));
      expect(added.payload, {'b': 2});
      expect(await pendingIds(outbox), [added.id]);
    });

    test('a coalescing add that runs while the lane goes is either '
        'reported or stays, never lost', () async {
      late Outbox outbox;
      Future<OutboxEntry>? adding;
      outbox = outboxWith((entry) {
        if (entry.type != 'create') return const SendResult.done();
        // Not awaited: it meets the flush while the lane is removed.
        adding = outbox.add('note', const {'b': 2}, lane: 'b:1');
        return refused;
      }, coalesce: (waiting, added) => {...waiting.payload, ...added.payload});
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {'a': 1}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();
      final added = await adding!;

      final reported = [
        for (final d in report.dropped)
          if (d.entry.payload.containsKey('b')) d.entry.id,
      ];
      final kept = [
        for (final entry in await outbox.pending())
          if (entry.payload.containsKey('b')) entry.id,
      ];
      expect(reported.length + kept.length, 1);
      expect([...reported, ...kept].single, added.id);
      // The write the hook joined keeps what it had.
      final a2 = [
        ...[for (final d in report.dropped) d.entry],
        ...await outbox.pending(),
      ].where((entry) => entry.id == 'a2');
      expect(a2.single.payload['a'], 1);
    });
  });

  group('together with the other things a flush does', () {
    test(
      'a write behind that is too old is reported once, as behind',
      () async {
        final outbox = outboxWith(refuseCreates);
        await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
        await outbox.add(
          'late',
          const {},
          id: 'a2',
          lane: 'b:1',
          expiresAt: start.add(const Duration(minutes: 1)),
        );
        now = start.add(const Duration(minutes: 5));

        final report = await outbox.flush();

        expect(ids(report.dropped), ['a1', 'a2']);
        expect(report.dropped.last.behind, 'a1');
        expect(report.dropped.last.expired, isFalse);
        expect(report.dropped.last.reason, 'refused');
      },
    );

    test('a write that is too old in front of it is reported as '
        'expired', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add(
        'late',
        const {},
        id: 'a0',
        lane: 'b:1',
        expiresAt: start.add(const Duration(minutes: 1)),
      );
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      now = start.add(const Duration(minutes: 5));

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a0', 'a1', 'a2']);
      expect([for (final d in report.dropped) d.expired], [true, false, false]);
      expect([for (final d in report.dropped) d.behind], [null, null, 'a1']);
    });

    test('flush(lane:) of that lane takes it and nothing else', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'x1', lane: 'b:2');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush(lane: 'b:1');

      expect(ids(report.dropped), ['a1', 'a2']);
      expect(requests, ['a1']);
      expect(await pendingIds(outbox), ['x1']);
      expect(report.waiting, 1);
    });

    test('a refused create of another lane does not touch a lane a '
        'flush(lane:) left out', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'x1', lane: 'b:2');

      final report = await outbox.flush(lane: 'b:2');

      expect(report.dropped, isEmpty);
      expect(await pendingIds(outbox), ['a1', 'a2']);
    });

    test('after a failed attempt and a second one with retryNow', () async {
      var answer = const SendResult.retry('HTTP 503');
      final outbox = outboxWith((_) => answer);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.flush();

      answer = refused;
      final waited = await outbox.flush();
      final report = await outbox.flush(retryNow: true);

      expect(waited.dropped, isEmpty);
      expect(ids(report.dropped), ['a1', 'a2']);
      expect(report.dropped.first.entry.attempts, 1);
      expect(report.dropped.first.entry.lastError, 'HTTP 503');
    });

    test('two lanes refused in one flush are each reported with their '
        'own write in front', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'create'
            ? SendResult.discardLane('refused ${entry.id}')
            : const SendResult.done(),
      );
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('create', const {}, id: 'c1', lane: 'b:3');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'c2', lane: 'b:3');

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'a2', 'c1', 'c2']);
      expect(
        [for (final d in report.dropped) d.behind],
        [null, 'a1', null, 'c1'],
      );
      expect(
        [for (final d in report.dropped) d.reason],
        ['refused a1', 'refused a1', 'refused c1', 'refused c1'],
      );
      expect(requests, ['a1', 'c1']);
    });

    test('toString counts every write that went', () async {
      final outbox = outboxWith(refuseCreates);
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();

      expect(
        '$report',
        'FlushReport(sent: 0, dropped: 2, failed: 0, waiting: 0)',
      );
    });

    test('with a budget that is used up by the refused request, the '
        'lane still goes', () async {
      final outbox = outboxWith((entry) {
        now = now.add(const Duration(seconds: 30));
        return refuseCreates(entry);
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'x1', lane: 'b:2');

      final report = await outbox.flush(budget: const Duration(seconds: 20));

      expect(ids(report.dropped), ['a1', 'a2']);
      expect(report.outOfTime, isTrue);
      expect(await pendingIds(outbox), ['x1']);
    });
  });

  group('while the writes behind are being removed', () {
    late _SlowStore slow;

    // Runs [then] once: when the flush has read the list of the lane that
    // goes, and before it takes the first write behind.
    Outbox refusing(void Function(Outbox outbox) then, {OutboxCoalescer? c}) {
      late Outbox outbox;
      outbox = outboxWith((entry) {
        if (entry.type != 'create') return const SendResult.done();
        slow.onLoadAll = () {
          slow.onLoadAll = null;
          then(outbox);
        };
        return refused;
      }, coalesce: c);
      return outbox;
    }

    setUp(() => store = slow = _SlowStore());

    test('a write the app moves to another lane by its id is not taken '
        'and is sent', () async {
      Future<OutboxEntry>? moving;
      final outbox = refusing((outbox) {
        moving = outbox.add('note', const {'v': 2}, id: 'a2', lane: 'b:2');
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {'v': 1}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();
      await moving;

      expect(ids(report.dropped), ['a1', 'a3']);
      final sent = report.sent.single;
      expect(sent.id, 'a2');
      expect(sent.lane, 'b:2');
      expect(sent.payload, {'v': 2});
      expect(requests, ['a1', 'a2']);
    });

    test('a write the app replaces is reported as the app left it', () async {
      Future<OutboxEntry>? replacing;
      final outbox = refusing((outbox) {
        replacing = outbox.add('note', const {'v': 2}, id: 'a2', lane: 'b:1');
      });
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {'v': 1}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();
      await replacing;

      expect(ids(report.dropped), ['a1', 'a2']);
      expect(report.dropped.last.entry.payload, {'v': 2});
      expect(await outbox.pending(), isEmpty);
    });

    test('a write the app takes back is the app\'s, not the '
        'report\'s', () async {
      Future<bool>? removing;
      final outbox = refusing((outbox) => removing = outbox.remove('a2'));
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');

      final report = await outbox.flush();

      expect(await removing, isTrue);
      expect(ids(report.dropped), ['a1', 'a3']);
      expect(await outbox.pending(), isEmpty);
    });

    test('a write dropExpired is removing is reported there and not '
        'twice', () async {
      // dropExpired starts when the flush removes the refused write, so
      // it has claimed the late write before the flush reads the lane,
      // and the store still lists that write when the flush does.
      slow.removeTicks = 1;
      Future<List<DroppedEntry>>? expiring;
      final outbox = outboxWith(refuseCreates);
      slow.onRemove = (id) {
        if (id == 'a1') expiring ??= outbox.dropExpired();
      };
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add(
        'late',
        const {},
        id: 'a2',
        lane: 'b:1',
        expiresAt: start.add(const Duration(minutes: 1)),
      );
      await outbox.add('note', const {}, id: 'a3', lane: 'b:1');
      now = start.add(const Duration(minutes: 5));

      final report = await outbox.flush();
      final expired = await expiring!;

      expect(ids(expired), ['a2']);
      expect(expired.single.expired, isTrue);
      expect(ids(report.dropped), ['a1', 'a3']);
      expect(await outbox.pending(), isEmpty);
    });

    test('a merge that is being saved is waited for, and the merged '
        'write goes', () async {
      // The merged payload is still on its way to the store when the
      // flush reaches the write.
      slow.putTicks = 0;
      late Outbox outbox;
      Future<OutboxEntry>? adding;
      outbox = outboxWith((entry) {
        if (entry.type != 'create') return const SendResult.done();
        slow
          ..putTicks = 3
          ..removeTicks = 1;
        adding = outbox.add('note', const {'b': 2}, lane: 'b:1');
        return refused;
      }, coalesce: (waiting, added) => {...waiting.payload, ...added.payload});
      await outbox.add('create', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {'a': 1}, id: 'a2', lane: 'b:1');

      final report = await outbox.flush();
      final added = await adding!;

      expect(added.id, 'a2');
      expect(ids(report.dropped), ['a1', 'a2']);
      expect(report.dropped.last.entry.payload, {'a': 1, 'b': 2});
      expect(await outbox.pending(), isEmpty);
    });
  });

  group('DroppedEntry.behind', () {
    test('is null unless given', () {
      final entry = OutboxEntry(
        id: 'a',
        type: 't',
        payload: const {},
        createdAt: start,
      );

      expect(DroppedEntry(entry, 'why').behind, isNull);
      expect(DroppedEntry(entry, 'why', expired: true).behind, isNull);
      expect(DroppedEntry(entry, 'why', behind: 'b').behind, 'b');
      expect(DroppedEntry(entry, 'why', behind: 'b').expired, isFalse);
    });

    test('is null for a write that expired or was given up', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retry('HTTP 500'),
        maxAttempts: 1,
      );
      await outbox.add('a', const {}, id: 'a1', lane: 'x');
      await outbox.add('a', const {}, id: 'b1', lane: 'y', expiresAt: start);

      final report = await outbox.flush();

      expect(ids(report.dropped), ['a1', 'b1']);
      expect([for (final d in report.dropped) d.behind], [null, null]);
      expect(await outbox.dropExpired(), isEmpty);
    });
  });

  group('removeLane and a write that changed its lane', () {
    test('a write moved to another lane by its id while the call runs '
        'stays', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('note', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final removing = outbox.removeLane('b:1');
      // The list has been asked for; this lands before the writes are
      // taken one by one.
      final moving = outbox.add('note', const {'v': 2}, id: 'a2', lane: 'b:2');
      final removed = await removing;
      await moving;

      expect([for (final entry in removed) entry.id], ['a1']);
      final kept = (await outbox.pending()).single;
      expect(kept.id, 'a2');
      expect(kept.lane, 'b:2');
      expect(kept.payload, {'v': 2});
    });

    test('removeAll still takes a write whatever its lane is by '
        'then', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('note', const {}, id: 'a1', lane: 'b:1');
      await outbox.add('note', const {}, id: 'a2', lane: 'b:1');

      final removing = outbox.removeAll();
      final moving = outbox.add('note', const {'v': 2}, id: 'a2', lane: 'b:2');
      final removed = await removing;
      await moving;

      expect([for (final entry in removed) entry.id], ['a1', 'a2']);
      expect(removed.last.lane, 'b:2');
      expect(await outbox.pending(), isEmpty);
    });
  });
}

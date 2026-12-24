import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  final start = DateTime.utc(2026, 12, 8, 9);
  final tenPast = start.add(const Duration(minutes: 10));
  final halfPast = start.add(const Duration(minutes: 30));
  late DateTime now;
  late InMemoryOutboxStore store;
  late List<String> requests;

  const backoff = Backoff(
    initial: Duration(seconds: 2),
    max: Duration(minutes: 1),
    jitter: 0,
  );

  Outbox outboxWith(
    FutureOr<SendResult> Function(OutboxEntry entry) send, {
    OutboxStore? on,
    OutboxCoalescer? coalesce,
  }) => Outbox(
    store: on ?? store,
    send: (entry) async {
      requests.add(entry.type);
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

  group('dropExpired', () {
    test('returns an empty list for an empty outbox', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      expect(await outbox.dropExpired(), isEmpty);
    });

    test('leaves writes without a time and writes that are not due', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('plain', const {});
      await outbox.add('late', const {}, expiresAt: tenPast);
      now = tenPast.subtract(const Duration(microseconds: 1));

      expect(await outbox.dropExpired(), isEmpty);
      expect((await outbox.pending()).map((e) => e.type), ['plain', 'late']);
    });

    test('removes a write at its time, without a request', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('plain', const {});
      final late = await outbox.add('late', const {}, expiresAt: tenPast);
      now = tenPast;

      final dropped = await outbox.dropExpired();

      expect(dropped.single.entry.id, late.id);
      expect(dropped.single.expired, isTrue);
      expect(dropped.single.reason, 'Expired at 2026-12-08T09:10:00.000Z');
      expect((await outbox.pending()).single.type, 'plain');
      expect(requests, isEmpty);
    });

    test('returns the writes oldest first, from every lane', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('a', const {}, lane: 'x', expiresAt: halfPast);
      await outbox.add('b', const {}, lane: 'y');
      await outbox.add('c', const {}, lane: 'y', expiresAt: tenPast);
      await outbox.add('d', const {}, lane: 'x', expiresAt: tenPast);
      now = halfPast;

      final dropped = await outbox.dropExpired();

      expect(dropped.map((d) => d.entry.type), ['a', 'c', 'd']);
      expect((await outbox.pending()).single.type, 'b');
    });

    test('a second call finds nothing', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, expiresAt: tenPast);
      now = halfPast;

      expect(await outbox.dropExpired(), hasLength(1));
      expect(await outbox.dropExpired(), isEmpty);
    });

    test('drops a write that waits after a failed attempt', () async {
      final outbox = outboxWith((_) => const SendResult.retry('503'));
      await outbox.add('late', const {}, expiresAt: tenPast);
      await outbox.flush();
      now = tenPast;

      final dropped = await outbox.dropExpired();

      expect(dropped.single.entry.attempts, 1);
      expect(dropped.single.entry.lastError, '503');
      expect(await outbox.pending(), isEmpty);
    });

    test('the write behind it is no longer held back', () async {
      var fail = true;
      final outbox = outboxWith(
        (_) => fail ? const SendResult.retry() : const SendResult.done(),
      );
      await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
      await outbox.add('next', const {}, lane: 'x');
      await outbox.flush();
      expect(await outbox.nextDue(), start.add(const Duration(seconds: 2)));
      requests.clear();
      fail = false;
      // The waiting time of "late" (2 s) is cut short by its own end.
      now = tenPast;

      await outbox.dropExpired();

      expect(await outbox.nextDue(), now);
      final report = await outbox.flush();
      expect(requests, ['next']);
      expect(report.dropped, isEmpty);
      expect(report.isDrained, isTrue);
    });

    test('changes fires once for each write that was removed', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('a', const {}, expiresAt: tenPast);
      await outbox.add('b', const {}, expiresAt: tenPast);
      await outbox.add('c', const {});
      now = tenPast;
      var events = 0;
      outbox.changes.listen((_) => events++);

      await outbox.dropExpired();
      await pumpEventQueue();

      expect(events, 2);
    });

    test('changes does not fire when nothing was too old', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('c', const {}, expiresAt: tenPast);
      var events = 0;
      outbox.changes.listen((_) => events++);

      await outbox.dropExpired();
      await pumpEventQueue();

      expect(events, 0);
    });

    test('works after close, without events', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, expiresAt: tenPast);
      await outbox.close();
      now = tenPast;

      expect(await outbox.dropExpired(), hasLength(1));
    });

    test(
      'an error of the store is passed on, the others are removed',
      () async {
        final failing = _Store()..failRemoveOf = 'b';
        final outbox = outboxWith((_) => const SendResult.done(), on: failing);
        await outbox.add('a', const {}, id: 'a', expiresAt: tenPast);
        await outbox.add('b', const {}, id: 'b', expiresAt: tenPast);
        now = tenPast;
        var events = 0;
        outbox.changes.listen((_) => events++);

        await expectLater(outbox.dropExpired(), throwsStateError);
        await pumpEventQueue();
        expect(events, 1);

        failing.failRemoveOf = null;
        expect((await outbox.pending()).single.id, 'b');
        // Nothing is left marked: the next call takes the write.
        expect((await outbox.dropExpired()).single.entry.id, 'b');
      },
    );
  });

  group('dropExpired while a flush runs', () {
    test('leaves the write alone whose request is on its way', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      await outbox.add('late', const {}, expiresAt: tenPast);

      final flushing = outbox.flush();
      await pumpEventQueue();
      now = tenPast;
      expect(await outbox.dropExpired(), isEmpty);
      answer.complete(const SendResult.done());
      final report = await flushing;

      expect(report.sent.single.type, 'late');
      expect(report.dropped, isEmpty);
    });

    test('a failed attempt of that write: the next flush drops it', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      await outbox.add('late', const {}, expiresAt: tenPast);

      final flushing = outbox.flush();
      await pumpEventQueue();
      now = tenPast;
      await outbox.dropExpired();
      answer.complete(const SendResult.retry());
      await flushing;

      expect((await outbox.pending()).single.attempts, 1);
      final report = await outbox.flush();
      expect(report.dropped.single.expired, isTrue);
      expect(requests, ['late']);
    });

    test('takes the other writes while a request is on its way', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      await outbox.add('first', const {}, lane: 'x');
      await outbox.add('late', const {}, lane: 'y', expiresAt: tenPast);

      final flushing = outbox.flush();
      await pumpEventQueue();
      now = tenPast;
      final dropped = await outbox.dropExpired();
      answer.complete(const SendResult.done());
      final report = await flushing;

      expect(dropped.single.entry.type, 'late');
      expect(report.sent.single.type, 'first');
      expect(report.dropped, isEmpty);
      expect(requests, ['first']);
    });

    test('a write the flush is removing is in the flush report only', () async {
      final slow = _Store();
      final outbox = outboxWith((_) => const SendResult.done(), on: slow);
      await outbox.add('late', const {}, expiresAt: tenPast);
      now = tenPast;

      slow.holdRemove = Completer<void>();
      final flushing = outbox.flush();
      await pumpEventQueue();
      // The flush has handed the removal to the store; the store still
      // lists the write.
      expect(slow.removesStarted, 1);
      final dropping = outbox.dropExpired();
      await pumpEventQueue();
      slow.holdRemove!.complete();

      expect(await dropping, isEmpty);
      expect((await flushing).dropped.single.expired, isTrue);
      expect(slow.removesStarted, 1);
    });

    test(
      'a list read before the flush dropped the write is read again',
      () async {
        final slow = _Store();
        final outbox = outboxWith((_) => const SendResult.done(), on: slow);
        await outbox.add('late', const {}, expiresAt: tenPast);
        now = tenPast;

        // dropExpired reads the list and is held with the old answer.
        slow.holdLoadResult = Completer<void>();
        final dropping = outbox.dropExpired();
        await pumpEventQueue();
        final report = await outbox.flush();
        slow.holdLoadResult!.complete();

        expect(report.dropped.single.expired, isTrue);
        expect(await dropping, isEmpty);
        expect(slow.removesStarted, 1);
      },
    );

    test(
      'a write dropExpired is removing is not in the flush report',
      () async {
        final slow = _Store();
        final outbox = outboxWith((_) => const SendResult.done(), on: slow);
        await outbox.add('late', const {}, expiresAt: tenPast);
        await outbox.add('plain', const {});
        now = tenPast;

        slow.holdRemove = Completer<void>();
        final dropping = outbox.dropExpired();
        await pumpEventQueue();
        expect(slow.removesStarted, 1);
        final flushing = outbox.flush();
        await pumpEventQueue();
        slow.holdRemove!.complete();
        final report = await flushing;

        expect((await dropping).single.entry.type, 'late');
        expect(report.dropped, isEmpty);
        expect(report.sent.single.type, 'plain');
        expect(requests, ['plain']);
      },
    );
  });

  group('dropExpired and the app', () {
    test('a write replaced while the list was read is kept', () async {
      final slow = _Store();
      final outbox = outboxWith((_) => const SendResult.done(), on: slow);
      await outbox.add('late', const {'v': 1}, id: 'w', expiresAt: tenPast);
      now = tenPast;

      slow.holdLoadResult = Completer<void>();
      final dropping = outbox.dropExpired();
      await pumpEventQueue();
      // The app gives the write more time while the old list is on its way.
      await outbox.add('late', const {'v': 2}, id: 'w', expiresAt: halfPast);
      slow.holdLoadResult!.complete();

      expect(await dropping, isEmpty);
      expect((await outbox.pending()).single.payload, {'v': 2});
    });

    test('a write replaced while another is removed is kept', () async {
      final slow = _Store();
      final outbox = outboxWith((_) => const SendResult.done(), on: slow);
      await outbox.add('a', const {}, id: 'a', expiresAt: tenPast);
      await outbox.add('b', const {'v': 1}, id: 'b', expiresAt: tenPast);
      now = tenPast;

      // The store is slow with the first removal. Both are with the store
      // by then, so the new version of "b" comes after the removal of the
      // old one.
      slow.holdRemove = Completer<void>();
      final dropping = outbox.dropExpired();
      await pumpEventQueue();
      await outbox.add('b', const {'v': 2}, id: 'b', expiresAt: halfPast);
      slow.holdRemove!.complete();

      expect((await dropping).map((d) => d.entry.payload), [
        const <String, Object?>{},
        {'v': 1},
      ]);
      expect((await outbox.pending()).single.payload, {'v': 2});
    });

    test('a write the app is taking back is left to the app', () async {
      final slow = _Store();
      final outbox = outboxWith((_) => const SendResult.done(), on: slow);
      await outbox.add('late', const {}, id: 'w', expiresAt: tenPast);
      now = tenPast;

      slow.holdRemove = Completer<void>();
      final removing = outbox.remove('w');
      await pumpEventQueue();
      final dropping = outbox.dropExpired();
      await pumpEventQueue();
      slow.holdRemove!.complete();

      expect(await removing, isTrue);
      expect(await dropping, isEmpty);
      expect(slow.removesStarted, 1);
    });

    test('nothing is merged into a write that is being removed', () async {
      final slow = _Store();
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        on: slow,
        coalesce: (waiting, added) => {...waiting.payload, ...added.payload},
      );
      await outbox.add('note', const {'a': 1}, lane: 'x', expiresAt: tenPast);
      now = tenPast;

      slow.holdRemove = Completer<void>();
      final dropping = outbox.dropExpired();
      await pumpEventQueue();
      final adding = outbox.add(
        'note',
        const {'b': 2},
        lane: 'x',
        expiresAt: tenPast,
      );
      await pumpEventQueue();
      slow.holdRemove!.complete();
      final added = await adding;

      expect((await dropping).single.entry.payload, {'a': 1});
      // The new write is its own entry, with only its own payload.
      expect(added.payload, {'b': 2});
      expect((await outbox.pending()).single.id, added.id);
    });
  });

  group('FlushReport.toString', () {
    test('says how many dropped writes were too old', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'bad'
            ? const SendResult.discard('422')
            : const SendResult.done(),
      );
      await outbox.add('bad', const {}, lane: 'x');
      await outbox.add('late', const {}, lane: 'y', expiresAt: tenPast);
      await outbox.add('ok', const {}, lane: 'z');
      now = tenPast;

      expect(
        '${await outbox.flush()}',
        'FlushReport(sent: 1, dropped: 2 (1 expired), failed: 0, waiting: 0)',
      );
    });

    test('is as before when no dropped write was too old', () async {
      final outbox = outboxWith((_) => const SendResult.discard('422'));
      await outbox.add('bad', const {});

      expect(
        '${await outbox.flush()}',
        'FlushReport(sent: 0, dropped: 1, failed: 0, waiting: 0)',
      );
    });
  });
}

/// A store whose answers can be held back, to place a call between two
/// steps of another one.
final class _Store implements OutboxStore {
  final InMemoryOutboxStore _inner = InMemoryOutboxStore();

  /// The next [remove] waits for this after it was handed over.
  Completer<void>? holdRemove;

  /// The next [loadAll] reads at once and gives its answer after this.
  Completer<void>? holdLoadResult;

  String? failRemoveOf;
  int removesStarted = 0;

  // Each completer holds one call back, the first that meets it.
  final Set<Completer<void>> _used = {};

  @override
  Future<List<OutboxEntry>> loadAll() async {
    final entries = await _inner.loadAll();
    final hold = holdLoadResult;
    if (hold != null && _used.add(hold)) await hold.future;
    return entries;
  }

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) async {
    removesStarted++;
    if (id == failRemoveOf) throw StateError('disk full');
    final hold = holdRemove;
    if (hold != null && _used.add(hold)) await hold.future;
    await _inner.remove(id);
  }
}

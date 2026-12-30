import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

// Merges two profile updates into one and leaves everything else alone.
Map<String, Object?>? mergeProfile(OutboxEntry waiting, OutboxEntry added) {
  if (waiting.type != 'profile.update') return null;
  if (added.type != 'profile.update') return null;
  return {...waiting.payload, ...added.payload};
}

void main() {
  final start = DateTime.utc(2026, 12, 21, 9);
  late DateTime now;
  late InMemoryOutboxStore store;
  late List<Map<String, Object?>> requests;

  const backoff = Backoff(
    initial: Duration(seconds: 2),
    max: Duration(minutes: 1),
    jitter: 0,
  );

  Outbox outboxWith(
    FutureOr<SendResult> Function(OutboxEntry entry) send, {
    OutboxCoalescer? coalesce = mergeProfile,
    OutboxStore? on,
  }) => Outbox(
    store: on ?? store,
    send: (entry) async {
      requests.add(entry.payload);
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

  group('add with a coalesce hook', () {
    test('merges a write into the one that waits in its lane', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      await outbox.add('profile.update', {'name': 'A', 'city': 'X'});
      await outbox.add('profile.update', {'name': 'B'});

      expect((await outbox.pending()).single.payload, {
        'name': 'B',
        'city': 'X',
      });
    });

    test('returns the waiting write with its new payload', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      final first = await outbox.add('profile.update', {
        'name': 'A',
      }, lane: 'profile');
      now = start.add(const Duration(minutes: 1));

      final second = await outbox.add('profile.update', {
        'city': 'X',
      }, lane: 'profile');

      expect(second.id, first.id);
      expect(second.type, 'profile.update');
      expect(second.lane, 'profile');
      expect(second.createdAt, start);
      expect(second.attempts, 0);
      expect(second.payload, {'name': 'A', 'city': 'X'});
    });

    test('replaces the waiting write when the hook returns the new '
        'payload', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) => added.payload,
      );

      await outbox.add('profile.update', {'name': 'A', 'city': 'X'});
      await outbox.add('profile.update', {'name': 'B'});

      expect((await outbox.pending()).single.payload, {'name': 'B'});
    });

    test('keeps both writes when the hook returns null', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      await outbox.add('profile.update', {'name': 'A'});
      final second = await outbox.add('booking.create', {'serviceId': 'wash'});

      final pending = await outbox.pending();
      expect(pending.map((entry) => entry.type), [
        'profile.update',
        'booking.create',
      ]);
      expect(pending.last.id, second.id);
    });

    test('keeps both writes when the outbox has no hook', () async {
      final outbox = outboxWith((_) => const SendResult.done(), coalesce: null);

      await outbox.add('profile.update', {'name': 'A'});
      await outbox.add('profile.update', {'name': 'B'});

      expect(await outbox.pending(), hasLength(2));
    });

    test('hands the hook the waiting write and the new one', () async {
      final asked = <(OutboxEntry, OutboxEntry)>[];
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) {
          asked.add((waiting, added));
          return null;
        },
      );
      final first = await outbox.add('a', {'n': 1}, lane: 'x');

      final second = await outbox.add('b', {'n': 2}, lane: 'x');

      final (waiting, added) = asked.single;
      expect(waiting.id, first.id);
      expect(waiting.payload, {'n': 1});
      expect(added.id, second.id);
      expect(added.type, 'b');
      expect(added.payload, {'n': 2});
      expect(added.lane, 'x');
    });

    test('does not ask the hook when nothing waits in the lane', () async {
      var asked = 0;
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) {
          asked++;
          return added.payload;
        },
      );

      await outbox.add('t', const {}, lane: 'a');
      await outbox.add('t', const {}, lane: 'b');

      expect(asked, 0);
      expect(await outbox.pending(), hasLength(2));
    });

    test('asks only about the newest write of the lane', () async {
      final asked = <Object?>[];
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) {
          asked.add(waiting.payload['n']);
          return null;
        },
      );
      await outbox.add('t', {'n': 1}, lane: 'a');
      await outbox.add('t', {'n': 2}, lane: 'b');
      await outbox.add('t', {'n': 3}, lane: 'a');
      asked.clear();

      await outbox.add('t', {'n': 4}, lane: 'a');

      expect(asked, [3]);
    });

    test('does not merge across a write of another type in between, so '
        'the order in the lane stays', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', {'name': 'A'});
      await outbox.add('booking.create', {'serviceId': 'wash'});

      await outbox.add('profile.update', {'name': 'B'});

      expect((await outbox.pending()).map((entry) => entry.payload), [
        {'name': 'A'},
        {'serviceId': 'wash'},
        {'name': 'B'},
      ]);
    });

    test('leaves the merged write at its place among the lanes', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', {'name': 'A'}, lane: 'profile');
      await outbox.add('booking.create', const {}, lane: 'booking:42');

      await outbox.add('profile.update', {'name': 'B'}, lane: 'profile');

      expect((await outbox.pending()).map((entry) => entry.lane), [
        'profile',
        'booking:42',
      ]);
    });

    test('merges any number of writes into one request', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', {'name': 'A'});
      await outbox.add('profile.update', {'city': 'X'});
      await outbox.add('profile.update', {'name': 'B'});

      final report = await outbox.flush();

      expect(requests, [
        {'name': 'B', 'city': 'X'},
      ]);
      expect(report.sent.single.payload, {'name': 'B', 'city': 'X'});
      expect(report.isDrained, isTrue);
    });

    test('does not ask the hook for a write with an id of its own', () async {
      var asked = 0;
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) {
          asked++;
          return added.payload;
        },
      );
      await outbox.add('profile.update', {'name': 'A'});

      await outbox.add('profile.update', {'name': 'B'}, id: 'profile');

      expect(asked, 0);
      expect(await outbox.pending(), hasLength(2));
    });

    test('still replaces a write that is added with the same id', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      await outbox.add('profile.update', {'name': 'A', 'city': 'X'}, id: 'p');
      await outbox.add('profile.update', {'name': 'B'}, id: 'p');

      expect((await outbox.pending()).single.payload, {'name': 'B'});
    });

    test('merges into a write that was added with an id', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', {'name': 'A'}, id: 'profile');

      final merged = await outbox.add('profile.update', {'city': 'X'});

      expect(merged.id, 'profile');
      expect((await outbox.pending()).single.payload, {
        'name': 'A',
        'city': 'X',
      });
    });

    test('is not affected by later changes to the map the hook '
        'returned', () async {
      final returned = <String, Object?>{'name': 'B'};
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) => returned,
      );
      await outbox.add('profile.update', {'name': 'A'});

      final merged = await outbox.add('profile.update', {'name': 'B'});

      expect(() => merged.payload['name'] = 'C', throwsUnsupportedError);
    });

    test('saves nothing when the hook throws', () async {
      var failing = true;
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) =>
            failing ? throw StateError('cannot merge') : added.payload,
      );
      await outbox.add('profile.update', {'name': 'A'});

      await expectLater(
        outbox.add('profile.update', {'name': 'B'}),
        throwsStateError,
      );
      expect((await outbox.pending()).single.payload, {'name': 'A'});

      // The failed add does not block the next one.
      failing = false;
      await outbox.add('profile.update', {'name': 'C'});
      expect((await outbox.pending()).single.payload, {'name': 'C'});
    });

    test('takes back the merged write as one', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', {'name': 'A'});
      final merged = await outbox.add('profile.update', {'city': 'X'});

      expect(await outbox.remove(merged.id), isTrue);

      expect(await outbox.pending(), isEmpty);
    });

    test('merges again after the merged write was delivered', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', {'name': 'A'});
      await outbox.add('profile.update', {'city': 'X'});
      await outbox.flush();

      await outbox.add('profile.update', {'name': 'B'});
      await outbox.add('profile.update', {'city': 'Y'});
      await outbox.flush();

      expect(requests, [
        {'name': 'A', 'city': 'X'},
        {'name': 'B', 'city': 'Y'},
      ]);
    });
  });

  group('a write that was tried before', () {
    test('is not merged into; the new write waits behind it', () async {
      var online = false;
      final outbox = outboxWith(
        (_) => online ? const SendResult.done() : const SendResult.retry(),
      );
      final first = await outbox.add('profile.update', {'name': 'A'});
      await outbox.flush();

      final second = await outbox.add('profile.update', {'city': 'X'});

      final pending = await outbox.pending();
      expect(second.id, isNot(first.id));
      expect(pending.map((entry) => entry.payload), [
        {'name': 'A'},
        {'city': 'X'},
      ]);
      expect(pending.first.attempts, 1);
      expect(
        pending.first.nextAttemptAt,
        start.add(const Duration(seconds: 2)),
      );

      // Both go out, in the order they were added.
      online = true;
      now = start.add(const Duration(seconds: 2));
      requests.clear();
      final report = await outbox.flush();
      expect(requests, [
        {'name': 'A'},
        {'city': 'X'},
      ]);
      expect(report.isDrained, isTrue);
    });

    test('does not stop later writes from merging behind it', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('profile.update', {'name': 'A'});
      await outbox.flush();

      await outbox.add('profile.update', {'city': 'X'});
      await outbox.add('profile.update', {'city': 'Y', 'zip': '1'});

      expect((await outbox.pending()).map((entry) => entry.payload), [
        {'name': 'A'},
        {'city': 'Y', 'zip': '1'},
      ]);
    });
  });

  group('a write that is being sent', () {
    // Adds a second profile update while the first one is on its way, and
    // answers the first request with [result].
    Future<(Outbox, FlushReport)> addDuringSend(SendResult result) async {
      late Outbox outbox;
      var first = true;
      outbox = outboxWith((_) async {
        if (!first) return const SendResult.done();
        first = false;
        await outbox.add('profile.update', {'city': 'X'});
        return result;
      });
      await outbox.add('profile.update', {'name': 'A'});

      return (outbox, await outbox.flush());
    }

    test('is not merged into when it is delivered', () async {
      final (outbox, report) = await addDuringSend(const SendResult.done());

      expect(report.sent.single.payload, {'name': 'A'});
      expect(report.waiting, 1);
      expect((await outbox.pending()).single.payload, {'city': 'X'});
    });

    test('is not merged into when it is refused', () async {
      final (outbox, report) = await addDuringSend(
        const SendResult.discard('HTTP 422'),
      );

      expect(report.dropped.single.entry.payload, {'name': 'A'});
      expect((await outbox.pending()).single.payload, {'city': 'X'});
    });

    test('is not merged into when it has to wait', () async {
      final (outbox, report) = await addDuringSend(
        const SendResult.retry('HTTP 503'),
      );

      final pending = await outbox.pending();
      expect(report.waiting, 2);
      expect(pending.map((entry) => entry.payload), [
        {'name': 'A'},
        {'city': 'X'},
      ]);
      expect(pending.map((entry) => entry.attempts), [1, 0]);
    });

    test('sends the new write with the next flush', () async {
      final (outbox, _) = await addDuringSend(const SendResult.done());

      final report = await outbox.flush();

      expect(requests, [
        {'name': 'A'},
        {'city': 'X'},
      ]);
      expect(report.isDrained, isTrue);
    });

    test('takes further writes into the new one, not into itself', () async {
      late Outbox outbox;
      var first = true;
      outbox = outboxWith((_) async {
        if (!first) return const SendResult.done();
        first = false;
        await outbox.add('profile.update', {'city': 'X'});
        await outbox.add('profile.update', {'zip': '1'});
        return const SendResult.done();
      });
      await outbox.add('profile.update', {'name': 'A'});

      await outbox.flush();

      expect((await outbox.pending()).single.payload, {
        'city': 'X',
        'zip': '1',
      });
    });

    test('is not merged into while the store still removes it', () async {
      final gated = _GatedStore(store);
      final outbox = outboxWith((_) => const SendResult.done(), on: gated);
      await outbox.add('profile.update', {'name': 'A'});
      gated.removeGate = Completer<void>();

      // The backend has answered; the store is busy removing the write.
      final flushing = outbox.flush();
      await pumpEventQueue();
      final adding = outbox.add('profile.update', {'city': 'X'});
      await pumpEventQueue();
      gated.removeGate!.complete();
      final report = await flushing;
      await adding;

      expect(report.sent.single.payload, {'name': 'A'});
      expect((await outbox.pending()).single.payload, {'city': 'X'});
    });

    test('is not merged into when it was sent while the list was '
        'read', () async {
      final gated = _GatedStore(store);
      final outbox = outboxWith((_) => const SendResult.done(), on: gated);
      await outbox.add('profile.update', {'name': 'A'});

      // The add reads the list, and gets it late: by then the flush has
      // delivered the write that the list still shows.
      gated.loadGate = Completer<void>();
      final adding = outbox.add('profile.update', {'city': 'X'});
      await pumpEventQueue();
      final gate = gated.loadGate!;
      gated.loadGate = null;
      final report = await outbox.flush();
      gate.complete();
      await adding;

      expect(report.sent.single.payload, {'name': 'A'});
      expect((await outbox.pending()).single.payload, {'city': 'X'});
    });
  });

  test('a write that was delivered while the list was read is not merged '
      'into', () async {
    final gated = _GatedStore(store);
    final answer = Completer<SendResult>();
    final outbox = outboxWith((_) => answer.future, on: gated);
    await outbox.add('profile.update', {'name': 'A'});

    // The request is on its way when the add starts to read the list. The
    // answer arrives and the write is removed before the add gets it.
    final flushing = outbox.flush();
    await pumpEventQueue();
    gated.loadGate = Completer<void>();
    final adding = outbox.add('profile.update', {'city': 'X'});
    await pumpEventQueue();
    final gate = gated.loadGate!;
    gated.loadGate = null;
    answer.complete(const SendResult.done());
    final report = await flushing;
    gate.complete();
    await adding;

    expect(report.sent.single.payload, {'name': 'A'});
    expect((await outbox.pending()).single.payload, {'city': 'X'});
  });

  group('a merge that the store is still saving', () {
    test('is waited for by the flush, which sends the merged '
        'payload once', () async {
      final gated = _GatedStore(store);
      final outbox = outboxWith((_) => const SendResult.done(), on: gated);
      await outbox.add('profile.update', {'name': 'A'});
      gated.putGate = Completer<void>();

      final adding = outbox.add('profile.update', {'city': 'X'});
      await pumpEventQueue();
      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(requests, isEmpty);
      gated.putGate!.complete();
      final report = await flushing;
      await adding;

      expect(requests, [
        {'name': 'A', 'city': 'X'},
      ]);
      expect(report.isDrained, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('does not hold up the flush when it fails', () async {
      final gated = _GatedStore(store);
      final outbox = outboxWith((_) => const SendResult.done(), on: gated);
      await outbox.add('profile.update', {'name': 'A'});
      gated.putGate = Completer<void>();

      final adding = outbox.add('profile.update', {'city': 'X'});
      final failed = expectLater(adding, throwsStateError);
      await pumpEventQueue();
      final flushing = outbox.flush();
      await pumpEventQueue();
      gated.putGate!.completeError(StateError('disk full'));
      final report = await flushing;
      await failed;

      expect(requests, [
        {'name': 'A'},
      ]);
      expect(report.isDrained, isTrue);
    });

    test('is seen by an add that was called right after it', () async {
      final gated = _GatedStore(store);
      final outbox = outboxWith((_) => const SendResult.done(), on: gated);
      await outbox.add('profile.update', {'name': 'A'});
      gated.putGate = Completer<void>();

      // Neither is awaited, the way two quick edits reach the outbox.
      final second = outbox.add('profile.update', {'city': 'X'});
      final third = outbox.add('profile.update', {'zip': '1'});
      await pumpEventQueue();
      gated.putGate!.complete();
      await Future.wait([second, third]);

      expect((await outbox.pending()).single.payload, {
        'name': 'A',
        'city': 'X',
        'zip': '1',
      });
    });
  });

  test('a write that is being taken back is not merged into', () async {
    final gated = _GatedStore(store);
    final outbox = outboxWith((_) => const SendResult.done(), on: gated);
    final first = await outbox.add('profile.update', {'name': 'A'});
    gated.removeGate = Completer<void>();

    final removing = outbox.remove(first.id);
    await pumpEventQueue();
    // The add waits for the store to be done with the removal.
    final adding = outbox.add('profile.update', {'city': 'X'});
    await pumpEventQueue();
    gated.removeGate!.complete();
    final second = await adding;

    expect(await removing, isTrue);
    expect(second.id, isNot(first.id));
    expect((await outbox.pending()).single.payload, {'city': 'X'});
  });

  group('changes', () {
    test('fires once for a write that was merged', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('profile.update', {'name': 'A'});
      await pumpEventQueue();
      var events = 0;
      outbox.changes.listen((_) => events++);

      await outbox.add('profile.update', {'city': 'X'});
      await pumpEventQueue();

      expect(events, 1);
      expect(await outbox.pending(), hasLength(1));
    });

    test('the store has the merged payload when the event '
        'arrives', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      final seen = <Map<String, Object?>>[];
      outbox.changes.listen((_) async {
        seen.add((await outbox.pending()).single.payload);
      });

      await outbox.add('profile.update', {'name': 'A'});
      await outbox.add('profile.update', {'city': 'X'});
      await pumpEventQueue();

      expect(seen.last, {'name': 'A', 'city': 'X'});
    });

    test('does not fire when the hook throws', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: (waiting, added) => throw StateError('cannot merge'),
      );
      await outbox.add('profile.update', {'name': 'A'});
      await pumpEventQueue();
      var events = 0;
      outbox.changes.listen((_) => events++);

      await expectLater(
        outbox.add('profile.update', {'name': 'B'}),
        throwsStateError,
      );
      await pumpEventQueue();

      expect(events, 0);
    });
  });

  test('nextDue stays now after a merge', () async {
    final outbox = outboxWith((_) => const SendResult.done());
    await outbox.add('profile.update', {'name': 'A'});
    now = start.add(const Duration(minutes: 3));

    await outbox.add('profile.update', {'city': 'X'});

    expect(await outbox.nextDue(), now);
  });
}

/// A store whose calls can be made to wait, like a store that is busy
/// writing to disk.
final class _GatedStore implements OutboxStore {
  _GatedStore(this._inner);

  final OutboxStore _inner;

  /// While set, `loadAll` reads the list and hands it over only when this
  /// completes, so the caller gets a list that may be out of date.
  Completer<void>? loadGate;

  /// While set, every `put` waits until this completes.
  Completer<void>? putGate;

  /// While set, every `remove` waits until this completes.
  Completer<void>? removeGate;

  @override
  Future<List<OutboxEntry>> loadAll() async {
    final entries = await _inner.loadAll();
    await loadGate?.future;
    return entries;
  }

  @override
  Future<void> put(OutboxEntry entry) async {
    await putGate?.future;
    await _inner.put(entry);
  }

  @override
  Future<void> remove(String id) async {
    await removeGate?.future;
    await _inner.remove(id);
  }
}

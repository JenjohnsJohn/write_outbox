import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

// The app takes a write back during a flush, and the store is slow to
// remove it. The flush starts no request for that write - the call decided
// that. It also starts no other request until the store has answered: it
// reads the list only when the store is done with every change it was
// handed. So the writes behind wait for the store, not for the write, and
// the report's `waiting` is counted after the removal.
//
// Each test holds back the store's removal of the write the app takes
// back, while the request for the write in front of it is on its way.
void main() {
  late _Slow store;
  late Outbox outbox;
  late List<String> requests;
  late Completer<SendResult> first;

  setUp(() async {
    store = _Slow();
    requests = [];
    first = Completer<SendResult>();
    outbox = Outbox(
      store: store,
      send: (entry) {
        requests.add(entry.id);
        return entry.id == 'a'
            ? first.future
            : Future.value(const SendResult.done());
      },
      backoff: const Backoff(jitter: 0),
      random: Random(1),
    );
    await outbox.add('booking.create', {'id': 1}, id: 'a', lane: 'one');
    await outbox.add('booking.cancel', {'id': 2}, id: 'b', lane: 'two');
    await outbox.add('booking.note', {'id': 2}, id: 'c', lane: 'two');
    await outbox.add('booking.create', {'id': 3}, id: 'd', lane: 'three');
  });

  Future<List<String>> waiting() async => [
    for (final entry in await outbox.pending()) entry.id,
  ];

  // Starts a flush, has [call] made while the request for `a` is on its
  // way, and answers that request once the store was asked to remove
  // [held]. Returns with the store still busy with that removal.
  Future<(Future<FlushReport>, Future<T>)> untilStoreIsBusy<T>(
    String held,
    Future<T> Function() call,
  ) async {
    store.hold(held);
    final flushing = outbox.flush();
    await pumpEventQueue();
    expect(requests, ['a']);
    final calling = call();
    // Listened to at once, so an error of the call is not an unhandled one.
    unawaited(calling.then<void>((_) {}, onError: (_) {}));
    await store.asked;
    first.complete(const SendResult.done());
    await pumpEventQueue();
    return (flushing, calling);
  }

  group('remove, while the store is busy with the removal', () {
    test('the flush starts no request, in that lane or in another', () async {
      final (flushing, calling) = await untilStoreIsBusy(
        'b',
        () => outbox.remove('b'),
      );
      var ended = false;
      unawaited(flushing.whenComplete(() => ended = true));
      await pumpEventQueue();

      expect(requests, ['a']);
      expect(ended, isFalse);

      store.release();
      await flushing;
      await calling;
    });

    test('once the store has answered, the writes behind are sent and the '
        'one taken back is not', () async {
      final (flushing, calling) = await untilStoreIsBusy(
        'b',
        () => outbox.remove('b'),
      );
      store.release();
      final report = await flushing;

      expect(await calling, isTrue);
      expect(requests, ['a', 'c', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'c', 'd']);
      expect(report.dropped, isEmpty);
      expect(report.failed, isEmpty);
    });

    test('the report does not count the write that was taken back', () async {
      outbox = Outbox(
        store: store,
        send: (entry) {
          requests.add(entry.id);
          if (entry.id == 'a') return first.future;
          return Future.value(const SendResult.retry('busy'));
        },
        backoff: const Backoff(jitter: 0),
        random: Random(1),
      );
      final (flushing, calling) = await untilStoreIsBusy(
        'b',
        () => outbox.remove('b'),
      );
      store.release();
      final report = await flushing;
      await calling;

      // c and d were tried and stay; b is gone and not among them.
      expect([for (final entry in report.failed) entry.id], ['c', 'd']);
      expect(report.waiting, 2);
      expect(await waiting(), ['c', 'd']);
    });

    test('a flush that delivers the rest is drained', () async {
      final (flushing, calling) = await untilStoreIsBusy(
        'b',
        () => outbox.remove('b'),
      );
      store.release();
      final report = await flushing;
      await calling;

      expect(report.waiting, 0);
      expect(report.isDrained, isTrue);
      expect(await waiting(), isEmpty);
    });

    test('when the store fails the removal, the error is the call\'s and the '
        'flush sends the write', () async {
      final (flushing, calling) = await untilStoreIsBusy(
        'b',
        () => outbox.remove('b'),
      );
      store.release(error: StateError('disk full'));
      final report = await flushing;

      await expectLater(calling, throwsStateError);
      // The call is over and took nothing, so the write is the flush's
      // to send again, in its place.
      expect(requests, ['a', 'b', 'c', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'b', 'c', 'd']);
      expect(report.isDrained, isTrue);
    });
  });

  group('removeLane, while the store is busy with its first removal', () {
    test('the flush starts no request until the store has answered, and '
        'then none for the lane', () async {
      final (flushing, calling) = await untilStoreIsBusy(
        'b',
        () => outbox.removeLane('two'),
      );
      expect(requests, ['a']);

      store.release();
      final report = await flushing;
      final removed = await calling;

      expect([for (final entry in removed) entry.id], ['b', 'c']);
      expect(requests, ['a', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'd']);
      expect(report.isDrained, isTrue);
    });
  });

  group('removeAll, while the store is busy with its first removal', () {
    test('the flush ends after the store has answered, with nothing left '
        'to count', () async {
      final (flushing, calling) = await untilStoreIsBusy('b', outbox.removeAll);
      expect(requests, ['a']);

      store.release();
      final report = await flushing;
      final removed = await calling;

      // a is in the list as well: its request was on its way at the call
      // and is not called back, so the flush still reports it as sent.
      expect([for (final entry in removed) entry.id], ['a', 'b', 'c', 'd']);
      expect(requests, ['a']);
      expect([for (final entry in report.sent) entry.id], ['a']);
      expect(report.waiting, 0);
    });
  });

  test('a store that answers at once shows none of this', () async {
    final flushing = outbox.flush();
    await pumpEventQueue();
    final removed = await outbox.remove('b');
    first.complete(const SendResult.done());
    final report = await flushing;

    expect(removed, isTrue);
    expect(requests, ['a', 'c', 'd']);
    expect(report.isDrained, isTrue);
  });
}

/// Passes every call on, and can hold one removal back until the test lets
/// it go or has it fail.
final class _Slow implements OutboxStore {
  final _inner = InMemoryOutboxStore();
  String? _heldId;
  Completer<void> _held = Completer<void>();
  Completer<void> _asked = Completer<void>();

  /// The removal of [id] waits until [release] is called.
  void hold(String id) {
    _heldId = id;
    _held = Completer<void>();
    _asked = Completer<void>();
  }

  /// Completes when the removal that is held back has been asked for.
  Future<void> get asked => _asked.future;

  /// Lets the removal go, or has it fail with [error].
  void release({Object? error}) =>
      error == null ? _held.complete() : _held.completeError(error);

  @override
  Future<List<OutboxEntry>> loadAll() => _inner.loadAll();

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) async {
    if (id == _heldId) {
      _heldId = null;
      _asked.complete();
      await _held.future;
    }
    await _inner.remove(id);
  }
}

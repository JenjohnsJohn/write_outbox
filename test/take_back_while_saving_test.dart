import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

// The app saves a write for one lane and, while the store is still busy
// with that save, takes back another write the flush is about to send.
// The call cannot read its list before the store is done, but it asked
// first: the flush makes no request for the write.
//
// The store double holds back the list the flush reads right before a
// request, and the save of the new write. Each test lets the flush wait
// for that list, has the app add and call, and then lets both go.
void main() {
  late _Stepped store;
  late Outbox outbox;
  late List<String> requests;

  setUp(() async {
    store = _Stepped();
    requests = [];
    outbox = Outbox(
      store: store,
      send: (entry) async {
        requests.add(entry.id);
        return const SendResult.done();
      },
      backoff: const Backoff(jitter: 0),
      random: Random(1),
    );
    await outbox.add('booking.cancel', {'id': 1}, id: 'a', lane: 'one');
    await outbox.add('booking.note', {'id': 1}, id: 'b', lane: 'one');
  });

  Future<List<String>> waiting() async => [
    for (final entry in await outbox.pending()) '${entry.id} ${entry.lane}',
  ];

  // Starts a flush and stops it at the list it reads before the request
  // for `a`. Then the app adds `c` to lane `two` - the store does not
  // finish that save yet - and makes [call] one microtask later. After that
  // the list and the save are let go.
  Future<(FlushReport, T)> whileSaving<T>(Future<T> Function() call) async {
    store.holdLists = true;
    final flushing = outbox.flush();
    await pumpEventQueue();
    store.lists.single.complete();
    await pumpEventQueue();
    expect(store.lists, hasLength(2), reason: 'the list before the request');
    expect(requests, isEmpty);

    final save = store.holdSaveOf('c');
    store.lists.last.complete();
    final adding = outbox.add(
      'booking.create',
      {'id': 2},
      id: 'c',
      lane: 'two',
    );
    await null;
    expect(requests, isEmpty, reason: 'the call comes before the request');
    final calling = call();
    // Listened to at once, so an error of the call is not an unhandled one.
    unawaited(calling.then<void>((_) {}, onError: (_) {}));

    store.release();
    await pumpEventQueue();
    save.complete();
    await adding;
    return (await flushing, await calling);
  }

  test('without a call the flush sends every write', () async {
    final (report, _) = await whileSaving(() async {});

    expect(requests, ['a', 'b']);
    expect([for (final entry in report.sent) entry.id], ['a', 'b']);
    // Added after the flush had read its list: the next flush sends it.
    expect(await waiting(), ['c two']);
  });

  test('remove: no request for the write, and it answers true', () async {
    final (report, removed) = await whileSaving(() => outbox.remove('a'));

    expect(removed, isTrue);
    expect(requests, ['b']);
    expect([for (final entry in report.sent) entry.id], ['b']);
    expect(report.dropped, isEmpty);
    expect(await waiting(), ['c two']);
  });

  test('removeLane: no request for a write of the lane', () async {
    final (report, removed) = await whileSaving(() => outbox.removeLane('one'));

    expect([for (final entry in removed) entry.id], ['a', 'b']);
    expect(requests, isEmpty);
    expect(report.sent, isEmpty);
    expect(report.dropped, isEmpty);
    expect(await waiting(), ['c two']);
  });

  test('removeLane for another lane leaves the flush as it is', () async {
    final (report, removed) = await whileSaving(
      () => outbox.removeLane('three'),
    );

    expect(removed, isEmpty);
    expect(requests, ['a', 'b']);
    expect([for (final entry in report.sent) entry.id], ['a', 'b']);
    expect(await waiting(), ['c two']);
  });

  test('removeAll: nothing is sent after the call', () async {
    final (report, removed) = await whileSaving(outbox.removeAll);

    expect(requests, isEmpty);
    expect(report.sent, isEmpty);
    expect(report.dropped, isEmpty);
    // The write that was being saved when the call was made is in the
    // store by the time the call reads its list, and is taken too.
    expect([for (final entry in removed) entry.id], ['a', 'b', 'c']);
    expect(await waiting(), isEmpty);
  });

  test('changes fires once for each write that is taken back', () async {
    var events = 0;
    final listening = outbox.changes.listen((_) => events++);
    addTearDown(listening.cancel);

    await whileSaving(() => outbox.removeLane('one'));
    await pumpEventQueue();

    // `a` and `b` taken back, `c` added.
    expect(events, 3);
  });
}

// An in-memory store that can hold back its lists and the save of one
// write.
final class _Stepped implements OutboxStore {
  final _inner = InMemoryOutboxStore();

  /// Whether a list waits until the test completes its entry in [lists].
  bool holdLists = false;

  /// One completer for each list that was asked for while [holdLists].
  final lists = <Completer<void>>[];

  String? _heldId;
  Completer<void>? _held;

  /// Holds back the save of the write with [id] until the returned
  /// completer is completed.
  Completer<void> holdSaveOf(String id) {
    _heldId = id;
    return _held = Completer<void>();
  }

  /// Lets every list go, the ones that wait and the ones to come.
  void release() {
    holdLists = false;
    for (final list in lists) {
      if (!list.isCompleted) list.complete();
    }
  }

  @override
  Future<List<OutboxEntry>> loadAll() async {
    // The entries as they are when the list is asked for.
    final entries = await _inner.loadAll();
    if (holdLists) {
      final list = Completer<void>();
      lists.add(list);
      await list.future;
    }
    return entries;
  }

  @override
  Future<void> put(OutboxEntry entry) async {
    if (entry.id == _heldId) await _held!.future;
    await _inner.put(entry);
  }

  @override
  Future<void> remove(String id) => _inner.remove(id);
}

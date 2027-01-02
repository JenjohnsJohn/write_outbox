import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

Map<String, Object?>? mergeProfile(OutboxEntry waiting, OutboxEntry added) {
  if (waiting.type != 'profile.update') return null;
  if (added.type != 'profile.update') return null;
  return {...waiting.payload, ...added.payload};
}

// A store that shows a save or a removal only when it is done with it:
// its changes wait in a queue, and a list is answered at once from what
// the queue has finished so far. `FileOutboxStore` works this way while
// it writes its file. The outbox asks for a list only when the store is
// done with everything it was handed, so each test here holds a change
// back, lets the other call run into it, and lets the change go.
void main() {
  final start = DateTime.utc(2026, 12, 30, 9);
  late DateTime now;
  late List<OutboxEntry> requests;
  late Future<SendResult> Function(OutboxEntry entry) answer;

  Outbox outboxOn(OutboxStore store) => Outbox(
    store: store,
    send: (entry) {
      requests.add(entry);
      return answer(entry);
    },
    coalesce: mergeProfile,
    now: () => now,
    random: Random(1),
  );

  setUp(() {
    now = start;
    requests = [];
    answer = (_) async => const SendResult.done();
  });

  Future<List<String>> waiting(Outbox outbox) async => [
    for (final entry in await outbox.pending())
      '${entry.id} ${entry.lane} ${entry.payload}',
  ];

  group('while the store is still saving a write the app replaced', () {
    late _QueueStore store;
    late Outbox outbox;

    setUp(() async {
      store = _QueueStore();
      outbox = outboxOn(store);
      await outbox.add('note', {'text': 'old'}, id: 'n');
    });

    test('a flush sends the new payload and the write is delivered', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'new'}, id: 'n');
      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(requests, isEmpty);

      hold.complete();
      await adding;
      final report = await flushing;

      expect(
        [for (final request in requests) request.payload],
        [
          {'text': 'new'},
        ],
      );
      expect(report.sent.single.payload, {'text': 'new'});
      expect(report.isDrained, isTrue);
      expect(await waiting(outbox), isEmpty);
    });

    test('a flush of its new lane finds it there', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'new'}, id: 'n', lane: 'b');
      final flushing = outbox.flush(lane: 'b');
      await pumpEventQueue();

      hold.complete();
      await adding;
      final report = await flushing;

      expect(report.sent.single.payload, {'text': 'new'});
      expect(await waiting(outbox), isEmpty);
    });

    test('remove takes the new one back, and it does not return', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'new'}, id: 'n');
      final removing = outbox.remove('n');
      await pumpEventQueue();

      hold.complete();
      await adding;

      expect(await removing, isTrue);
      expect(await waiting(outbox), isEmpty);
      expect((await outbox.flush()).sent, isEmpty);
    });

    test('removeAll returns the new payload', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'new'}, id: 'n');
      final removing = outbox.removeAll();
      await pumpEventQueue();

      hold.complete();
      await adding;

      expect((await removing).single.payload, {'text': 'new'});
      expect(await waiting(outbox), isEmpty);
    });

    test('dropExpired goes by the new time', () async {
      final hold = store.holdChanges();
      final adding = outbox.add(
        'note',
        {'text': 'new'},
        id: 'n',
        expiresAt: start.add(const Duration(minutes: 1)),
      );
      now = start.add(const Duration(minutes: 5));
      final dropping = outbox.dropExpired();
      await pumpEventQueue();

      hold.complete();
      await adding;

      expect((await dropping).single.entry.payload, {'text': 'new'});
      expect(await waiting(outbox), isEmpty);
    });
  });

  group('while the store is still saving a new write', () {
    late _QueueStore store;
    late Outbox outbox;

    setUp(() {
      store = _QueueStore();
      outbox = outboxOn(store);
    });

    test('a flush sends it', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'first'}, id: 'n');
      final flushing = outbox.flush();
      await pumpEventQueue();

      hold.complete();
      await adding;
      final report = await flushing;

      expect(report.sent.single.id, 'n');
      expect(report.isDrained, isTrue);
    });

    test('remove takes it back', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'first'}, id: 'n');
      final removing = outbox.remove('n');
      await pumpEventQueue();

      hold.complete();
      await adding;

      expect(await removing, isTrue);
      expect(await waiting(outbox), isEmpty);
    });

    test('removeAll takes it as well - nothing is left for the next '
        'sign-in', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'first'}, id: 'n');
      final removing = outbox.removeAll();
      await pumpEventQueue();

      hold.complete();
      await adding;

      expect((await removing).single.id, 'n');
      expect(await waiting(outbox), isEmpty);
    });

    test('removeLane takes it as well', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'first'}, id: 'n', lane: 'b');
      final removing = outbox.removeLane('b');
      await pumpEventQueue();

      hold.complete();
      await adding;

      expect((await removing).single.id, 'n');
      expect(await waiting(outbox), isEmpty);
    });

    test('an add with the coalesce hook joins it', () async {
      final hold = store.holdChanges();
      final first = outbox.add('profile.update', {'name': 'A'}, id: 'p');
      final second = outbox.add('profile.update', {'city': 'X'});
      await pumpEventQueue();

      hold.complete();
      await first;

      expect((await second).id, 'p');
      expect(await waiting(outbox), ['p default {name: A, city: X}']);
    });
  });

  group('while the store is still removing a write the app took back', () {
    late _QueueStore store;
    late Outbox outbox;

    setUp(() async {
      store = _QueueStore();
      outbox = outboxOn(store);
      await outbox.add('note', {'text': 'undone'}, id: 'n');
      await outbox.add('note', {'text': 'kept'}, id: 'k');
    });

    test('a flush makes no request for it', () async {
      final removing = outbox.remove('n');
      // The removal is with the store once `remove` has read the list.
      await pumpEventQueue();
      final hold = store.holdChanges();
      expect(store.waitingChanges, 0);
      final again = outbox.remove('k');
      await pumpEventQueue();
      expect(store.waitingChanges, 1);
      final flushing = outbox.flush();
      await pumpEventQueue();

      hold.complete();
      expect(await removing, isTrue);
      expect(await again, isTrue);
      final report = await flushing;

      expect(requests, isEmpty);
      expect(report.isDrained, isTrue);
    });

    test('a second remove of it answers false', () async {
      final hold = store.holdChanges();
      final first = outbox.remove('n');
      await pumpEventQueue();
      expect(store.waitingChanges, 1);
      final second = outbox.remove('n');
      await pumpEventQueue();

      hold.complete();

      expect(await first, isTrue);
      expect(await second, isFalse);
      expect(await waiting(outbox), ['k default {text: kept}']);
    });

    test('an add with the coalesce hook does not join it', () async {
      await outbox.removeAll();
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      final hold = store.holdChanges();
      final removing = outbox.remove('p');
      await pumpEventQueue();
      final adding = outbox.add('profile.update', {'city': 'X'});
      await pumpEventQueue();

      hold.complete();

      expect(await removing, isTrue);
      final added = await adding;
      expect(added.id, isNot('p'));
      expect(await waiting(outbox), ['${added.id} default {city: X}']);
    });
  });

  group('while the store is still busy with what a flush handed it', () {
    late _QueueStore store;
    late Outbox outbox;

    setUp(() {
      store = _QueueStore();
      outbox = outboxOn(store);
    });

    test('removeAll returns a write that failed as it was saved after the '
        'attempt', () async {
      await outbox.add('note', {'text': 'a'}, id: 'a');
      late Completer<void> hold;
      answer = (_) async {
        hold = store.holdChanges();
        return const SendResult.retry('503');
      };
      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(store.waitingChanges, 1);
      final removing = outbox.removeAll();
      await pumpEventQueue();

      hold.complete();
      final removed = await removing;
      await flushing;

      expect(removed.single.attempts, 1);
      expect(removed.single.lastError, '503');
      expect(await waiting(outbox), isEmpty);
    });

    test('a note that is being saved when its lane is refused goes with '
        'the lane', () async {
      await outbox.add('booking', const {}, id: 'b', lane: 'booking:1');
      late Completer<void> hold;
      late Future<OutboxEntry> adding;
      answer = (_) async {
        hold = store.holdChanges();
        adding = outbox.add(
          'note',
          {'text': 'late'},
          id: 'n',
          lane: 'booking:1',
        );
        return const SendResult.discardLane('refused');
      };
      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(store.waitingChanges, 2);

      hold.complete();
      await adding;
      final report = await flushing;

      expect(
        [for (final dropped in report.dropped) dropped.entry.id],
        ['b', 'n'],
      );
      expect(report.dropped.last.behind, 'b');
      expect(await waiting(outbox), isEmpty);
    });
  });

  group('the list is asked for', () {
    late _QueueStore store;
    late Outbox outbox;

    setUp(() {
      store = _QueueStore();
      outbox = outboxOn(store);
    });

    test('only when the store is done with every change', () async {
      final hold = store.holdChanges();
      final adding = [
        outbox.add('note', {'text': 'a'}, id: 'a'),
        outbox.add('note', {'text': 'b'}, id: 'b'),
        outbox.add('note', {'text': 'c'}, id: 'c'),
      ];
      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(store.reads, 0);

      hold.complete();
      await Future.wait(adding);
      final report = await flushing;

      expect([for (final entry in report.sent) entry.id], ['a', 'b', 'c']);
    });

    test('again after a save that failed', () async {
      store.failNextPut = StateError('disk full');
      await expectLater(
        outbox.add('note', {'text': 'a'}, id: 'a'),
        throwsStateError,
      );

      await outbox.add('note', {'text': 'b'}, id: 'b');
      final report = await outbox.flush();

      expect(report.sent.single.id, 'b');
    });

    test('again after a removal that failed', () async {
      await outbox.add('note', {'text': 'a'}, id: 'a');
      store.failNextRemove = StateError('disk full');
      await expectLater(outbox.remove('a'), throwsStateError);

      expect(await outbox.remove('a'), isTrue);
      expect((await outbox.flush()).isDrained, isTrue);
    });

    test('by pending as the store answers it: the write that is being '
        'saved is not in it yet', () async {
      final hold = store.holdChanges();
      final adding = outbox.add('note', {'text': 'a'}, id: 'a');

      expect(await outbox.pending(), isEmpty);

      hold.complete();
      await adding;
      expect(await outbox.pending(), hasLength(1));
    });
  });

  group('with FileOutboxStore', () {
    late Directory directory;
    late _Watched store;
    late Outbox outbox;

    setUp(() async {
      directory = await Directory.systemTemp.createTemp('write_outbox_slow');
      store = _Watched(FileOutboxStore(File('${directory.path}/outbox.jsonl')));
      outbox = outboxOn(store);
    });

    tearDown(() => directory.delete(recursive: true));

    // The flush saves the failed attempt of `a`, and while the file is
    // written the app replaces `n`. The store has that save in its queue
    // when the flush goes on to `n`.
    test('a write replaced while the flush saves a failed attempt is sent '
        'in its new version and delivered', () async {
      answer = (entry) async => entry.id == 'a'
          ? const SendResult.retry('503')
          : const SendResult.done();
      await outbox.add('booking', const {}, id: 'a', lane: 'a');
      await outbox.add('note', {'text': 'old'}, id: 'n', lane: 'b');
      Future<OutboxEntry>? adding;
      store.onPut = (entry) {
        if (entry.id != 'a' || entry.attempts != 1) return;
        adding = Future.microtask(
          () => outbox.add('note', {'text': 'new'}, id: 'n', lane: 'b'),
        );
      };

      final report = await outbox.flush();
      await adding;

      expect(
        [for (final request in requests) '${request.id} ${request.payload}'],
        ['a {}', 'n {text: new}'],
      );
      expect(
        [for (final entry in report.sent) entry.payload],
        [
          {'text': 'new'},
        ],
      );
      expect(await waiting(outbox), ['a a {}']);
    });
  }, testOn: 'vm');
}

/// A store whose changes wait in a queue and whose list shows only the
/// changes the queue has finished.
final class _QueueStore implements OutboxStore {
  final InMemoryOutboxStore _inner = InMemoryOutboxStore();
  Future<void> _last = Future.value();
  Completer<void>? _hold;

  /// How often `loadAll` was called.
  int reads = 0;

  /// The changes that were handed over and are not in the list yet.
  int waitingChanges = 0;

  Object? failNextPut;
  Object? failNextRemove;

  /// Every change from now on waits until the returned completer
  /// completes; the changes then go through in the order they came.
  Completer<void> holdChanges() => _hold = Completer<void>();

  @override
  Future<List<OutboxEntry>> loadAll() {
    reads++;
    return _inner.loadAll();
  }

  @override
  Future<void> put(OutboxEntry entry) {
    final error = failNextPut;
    failNextPut = null;
    return _queue(() => error == null ? _inner.put(entry) : throw error);
  }

  @override
  Future<void> remove(String id) {
    final error = failNextRemove;
    failNextRemove = null;
    return _queue(() => error == null ? _inner.remove(id) : throw error);
  }

  Future<void> _queue(Future<void> Function() change) {
    final hold = _hold;
    waitingChanges++;
    Future<void> run() async {
      await hold?.future;
      try {
        await change();
      } finally {
        waitingChanges--;
      }
    }

    final result = _last.then((_) => run(), onError: (_) => run());
    _last = result.then<void>((_) {}, onError: (_) {});
    return result;
  }
}

/// Passes every call on and tells the test when `put` was called.
final class _Watched implements OutboxStore {
  _Watched(this._inner);

  final OutboxStore _inner;
  void Function(OutboxEntry entry)? onPut;

  @override
  Future<List<OutboxEntry>> loadAll() => _inner.loadAll();

  @override
  Future<void> put(OutboxEntry entry) {
    final saving = _inner.put(entry);
    onPut?.call(entry);
    return saving;
  }

  @override
  Future<void> remove(String id) => _inner.remove(id);
}

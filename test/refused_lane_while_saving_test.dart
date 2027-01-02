import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

// The backend refuses a booking and the sender answers `discardLane`. The
// flush removes the booking and then reads the list to find the writes
// behind it. At that moment the store may still be busy with a save of
// the app - a note for the same booking, added while the flush was
// removing the booking. A store that shows a save only once it is done
// with it answers the list without the note; read then, the note would
// stay behind in a lane whose first write is gone.
//
// So the list of the lane is read only when the store is done. Each test
// has the app add at the moment the flush hands the removal of the
// booking to the store.
void main() {
  const lane = 'booking:42';
  late List<String> requests;

  Outbox outboxOn(OutboxStore store) => Outbox(
    store: store,
    send: (entry) async {
      requests.add(entry.id);
      return entry.type == 'booking.create'
          ? const SendResult.discardLane('slot taken')
          : const SendResult.done();
    },
    backoff: const Backoff(jitter: 0),
    random: Random(1),
  );

  setUp(() => requests = []);

  List<String> dropped(FlushReport report) => [
    for (final drop in report.dropped)
      '${drop.entry.id} ${drop.entry.payload} ${drop.behind}',
  ];

  Future<List<String>> waiting(Outbox outbox) async => [
    for (final entry in await outbox.pending()) '${entry.id} ${entry.lane}',
  ];

  group('a store that shows a save when it is done with it', () {
    late _QueueStore store;
    late Outbox outbox;

    setUp(() async {
      store = _QueueStore();
      outbox = outboxOn(store);
      await outbox.add('booking.create', {'slot': 1}, id: 'h', lane: lane);
      await outbox.add('booking.note', {'text': 'a'}, id: 'n1', lane: lane);
    });

    // Runs a flush. When it asks the store to remove the booking, the app
    // makes [adds]; the store finishes the removal and holds the saves
    // back. Once the flush has come to rest, the saves are let go.
    Future<FlushReport> whileSaving(
      List<Future<OutboxEntry>> Function() adds,
    ) async {
      late Completer<void> hold;
      late List<Future<OutboxEntry>> adding;
      store.onRemove = (id) {
        if (id != 'h') return;
        store.onRemove = null;
        hold = store.holdChangesAfterThis();
        adding = adds();
      };
      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(store.waitingChanges, adding.length, reason: 'the saves wait');
      expect(store.listed, isNot(contains('h')), reason: 'the booking went');

      hold.complete();
      await Future.wait(adding);
      return flushing;
    }

    test('without an add the booking and the note behind it go', () async {
      final report = await outbox.flush();

      expect(dropped(report), ['h {slot: 1} null', 'n1 {text: a} h']);
      expect(requests, ['h']);
      expect(await waiting(outbox), isEmpty);
    });

    test('a note that is being saved for the lane goes with it', () async {
      final report = await whileSaving(
        () => [
          outbox.add('booking.note', {'text': 'b'}, id: 'n2', lane: lane),
        ],
      );

      expect(dropped(report), [
        'h {slot: 1} null',
        'n1 {text: a} h',
        'n2 {text: b} h',
      ]);
      expect(requests, ['h'], reason: 'no request for a note');
      expect(report.isDrained, isTrue);
      expect(await waiting(outbox), isEmpty);
    });

    test('the lane is not read before the save is done', () async {
      late Completer<void> hold;
      late Future<OutboxEntry> adding;
      store.onRemove = (id) {
        if (id != 'h') return;
        store.onRemove = null;
        hold = store.holdChangesAfterThis();
        adding = outbox.add(
          'booking.note',
          {'text': 'b'},
          id: 'n2',
          lane: lane,
        );
      };
      final flushing = outbox.flush();
      await pumpEventQueue();
      final reads = store.reads;
      await pumpEventQueue();

      expect(store.reads, reads, reason: 'no list while the store saves');
      expect(store.listed, ['n1'], reason: 'nothing taken on an old list');

      hold.complete();
      await adding;
      await flushing;
      expect(store.listed, isEmpty);
    });

    test('three notes added without awaiting each one all go', () async {
      final report = await whileSaving(
        () => [
          for (final id in ['n2', 'n3', 'n4'])
            outbox.add('booking.note', {'text': id}, id: id, lane: lane),
        ],
      );

      expect(dropped(report), [
        'h {slot: 1} null',
        'n1 {text: a} h',
        'n2 {text: n2} h',
        'n3 {text: n3} h',
        'n4 {text: n4} h',
      ]);
      expect(requests, ['h']);
      expect(await waiting(outbox), isEmpty);
    });

    test('a write of another lane that is being saved stays and is not '
        'reported', () async {
      final report = await whileSaving(
        () => [
          outbox.add('profile.update', {'name': 'x'}, id: 'p', lane: 'me'),
        ],
      );

      expect(dropped(report), ['h {slot: 1} null', 'n1 {text: a} h']);
      expect(requests, ['h']);
      expect(report.waiting, 1);
      expect(await waiting(outbox), ['p me']);
    });

    test('a write that is being moved into the lane by its id goes with '
        'it', () async {
      await outbox.add('booking.note', {'text': 'c'}, id: 'm', lane: 'other');

      final report = await whileSaving(
        () => [
          outbox.add('booking.note', {'text': 'c'}, id: 'm', lane: lane),
        ],
      );

      expect(dropped(report), [
        'h {slot: 1} null',
        'n1 {text: a} h',
        'm {text: c} h',
      ]);
      expect(requests, ['h'], reason: 'not sent from the lane it was in');
      expect(await waiting(outbox), isEmpty);
    });

    test('a note that is being moved out of the lane by its id is sent '
        'from its new lane', () async {
      final report = await whileSaving(
        () => [
          outbox.add('booking.note', {'text': 'a'}, id: 'n1', lane: 'other'),
        ],
      );

      // The flush had the note on its list and sends it from where it is.
      expect(dropped(report), ['h {slot: 1} null']);
      expect(requests, ['h', 'n1']);
      expect(report.sent.single.lane, 'other');
      expect(await waiting(outbox), isEmpty);
    });

    test('a save that fails is the caller\'s error, and the lane still '
        'goes', () async {
      late Completer<void> hold;
      late Future<OutboxEntry> adding;
      Object? error;
      store.onRemove = (id) {
        if (id != 'h') return;
        store.onRemove = null;
        hold = store.holdChangesAfterThis();
        store.failNextPut = StateError('disk full');
        adding = outbox.add(
          'booking.note',
          {'text': 'b'},
          id: 'n2',
          lane: lane,
        );
        unawaited(
          adding.then<void>(
            (_) {},
            onError: (Object e) {
              error = e;
            },
          ),
        );
      };
      final flushing = outbox.flush();
      await pumpEventQueue();

      hold.complete();
      final report = await flushing;

      expect(error, isStateError);
      expect(dropped(report), ['h {slot: 1} null', 'n1 {text: a} h']);
      expect(await waiting(outbox), isEmpty);
    });
  });

  group('FileOutboxStore', () {
    late Directory directory;
    late _Watched store;
    late Outbox outbox;

    setUp(() async {
      directory = await Directory.systemTemp.createTemp('write_outbox_lane');
      store = _Watched(FileOutboxStore(File('${directory.path}/outbox.jsonl')));
      outbox = outboxOn(store);
      await outbox.add('booking.create', {'slot': 1}, id: 'h', lane: lane);
      await outbox.add('booking.note', {'text': 'a'}, id: 'n1', lane: lane);
    });

    tearDown(() => directory.delete(recursive: true));

    // The add comes one microtask after the flush handed the removal over,
    // when the store has begun to write its file: the save waits behind
    // that and the list does not show it yet.
    test('a note added while the booking is removed from the file goes '
        'with the lane', () async {
      final adding = Completer<OutboxEntry>();
      store.onRemove = (id) async {
        if (id != 'h') return;
        store.onRemove = null;
        await null;
        adding.complete(
          outbox.add('booking.note', {'text': 'b'}, id: 'n2', lane: lane),
        );
      };

      final report = await outbox.flush();
      await adding.future;

      expect(dropped(report), [
        'h {slot: 1} null',
        'n1 {text: a} h',
        'n2 {text: b} h',
      ]);
      expect(requests, ['h']);
      expect(await waiting(outbox), isEmpty);
      // What a new start of the app would find.
      final reopened = FileOutboxStore(File('${directory.path}/outbox.jsonl'));
      expect(await reopened.loadAll(), isEmpty);
    });
  }, testOn: 'vm');
}

// Changes wait in a queue and go through in the order they came; a list
// is answered at once from what the queue has finished so far.
final class _QueueStore implements OutboxStore {
  final InMemoryOutboxStore _inner = InMemoryOutboxStore();
  final List<String> _ids = [];
  Future<void> _last = Future.value();
  Completer<void>? _hold;

  /// Called when a removal is handed over, after it has joined the queue.
  void Function(String id)? onRemove;

  /// How often `loadAll` was called.
  int reads = 0;

  /// The changes that were handed over and are not in the list yet.
  int waitingChanges = 0;

  Object? failNextPut;

  /// The ids a list would show right now.
  List<String> get listed => List.of(_ids);

  /// Every change handed over from now on waits until the returned
  /// completer completes. The ones in the queue already go through.
  Completer<void> holdChangesAfterThis() => _hold = Completer<void>();

  @override
  Future<List<OutboxEntry>> loadAll() {
    reads++;
    return _inner.loadAll();
  }

  @override
  Future<void> put(OutboxEntry entry) {
    final error = failNextPut;
    failNextPut = null;
    return _queue(() async {
      if (error != null) throw error;
      await _inner.put(entry);
      if (!_ids.contains(entry.id)) _ids.add(entry.id);
    });
  }

  @override
  Future<void> remove(String id) {
    final removing = _queue(() async {
      await _inner.remove(id);
      _ids.remove(id);
    });
    onRemove?.call(id);
    return removing;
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

/// Passes every call on and tells the test when `remove` was called.
final class _Watched implements OutboxStore {
  _Watched(this._inner);

  final OutboxStore _inner;
  void Function(String id)? onRemove;

  @override
  Future<List<OutboxEntry>> loadAll() => _inner.loadAll();

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) {
    final removing = _inner.remove(id);
    onRemove?.call(id);
    return removing;
  }
}

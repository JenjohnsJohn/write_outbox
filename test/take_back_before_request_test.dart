import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

// The app takes a write back while a flush is busy with the write in
// front of it, and the store has not answered the call's list yet. The
// request for that write has not started, so none is made: the call asked
// first. Each test holds back the store's removal of the write the flush
// has just delivered, lets the app call, and lets the removal go.
void main() {
  final start = DateTime.utc(2026, 12, 31, 9);
  late DateTime now;
  late _Watched store;
  late Outbox outbox;
  late List<String> requests;
  late Future<SendResult> Function(OutboxEntry entry) answer;

  Outbox outboxOn(OutboxStore inner) {
    store = _Watched(inner);
    return Outbox(
      store: store,
      send: (entry) {
        requests.add(entry.id);
        return answer(entry);
      },
      backoff: const Backoff(jitter: 0),
      now: () => now,
      random: Random(1),
    );
  }

  setUp(() {
    now = start;
    requests = [];
    answer = (_) async => const SendResult.done();
    outbox = outboxOn(InMemoryOutboxStore());
  });

  Future<List<String>> waiting() async => [
    for (final entry in await outbox.pending()) '${entry.id} ${entry.lane}',
  ];

  // Runs [flush] and has [call] made while the store is still busy with
  // the removal of [after], the write the flush has just delivered.
  Future<(FlushReport, T)> whileSettling<T>(
    String after,
    Future<T> Function() call, {
    Future<FlushReport> Function()? flush,
  }) async {
    final removal = store.holdRemovalOf(after);
    final flushing = (flush ?? outbox.flush)();
    await store.removalCalled;
    final calling = call();
    // Listened to at once, so an error of the call is not an unhandled one.
    unawaited(calling.then<void>((_) {}, onError: (_) {}));
    await pumpEventQueue();
    removal.complete();
    return (await flushing, await calling);
  }

  group('remove, called while the flush settles the write before', () {
    setUp(() async {
      await outbox.add('booking.create', {'id': 1}, id: 'a', lane: 'one');
      await outbox.add('booking.cancel', {'id': 2}, id: 'b', lane: 'two');
      await outbox.add('booking.note', {'id': 2}, id: 'c', lane: 'two');
    });

    test('has no request made for the write and answers true', () async {
      final (report, removed) = await whileSettling(
        'a',
        () => outbox.remove('b'),
      );

      expect(requests, ['a', 'c']);
      expect([for (final entry in report.sent) entry.id], ['a', 'c']);
      expect(report.dropped, isEmpty);
      expect(report.failed, isEmpty);
      expect(removed, isTrue);
      expect(await waiting(), isEmpty);
    });

    test('fires changes once for the write, not as a delivery', () async {
      final events = <void>[];
      final listening = outbox.changes.listen(events.add);

      await whileSettling('a', () => outbox.remove('b'));
      await pumpEventQueue();
      await listening.cancel();

      // a delivered, b taken back, c delivered.
      expect(events, hasLength(3));
    });

    test('for a write that is too old: the call has it, the flush does not '
        'report it', () async {
      await outbox.add(
        'booking.late',
        {'minutes': 10},
        id: 'l',
        lane: 'three',
        expiresAt: start.add(const Duration(minutes: 5)),
      );
      now = start.add(const Duration(minutes: 6));

      final (report, removed) = await whileSettling(
        'a',
        () => outbox.remove('l'),
      );

      expect(removed, isTrue);
      expect(report.dropped, isEmpty);
      expect(requests, ['a', 'b', 'c']);
    });

    test('for a write that waits after a failed attempt takes it back as '
        'well', () async {
      answer = (entry) async => entry.id == 'b'
          ? const SendResult.retry('busy')
          : const SendResult.done();
      await outbox.flush();
      requests.clear();
      await outbox.add('booking.create', {'id': 3}, id: 'a2', lane: 'one');

      final (report, removed) = await whileSettling(
        'a2',
        () => outbox.remove('b'),
      );

      expect(removed, isTrue);
      expect(requests, ['a2']);
      expect(report.failed, isEmpty);
      // c stood behind b when the flush read its list and waits with it.
      expect(await waiting(), ['c two']);
    });

    test('with an id the outbox does not have changes nothing', () async {
      final (report, removed) = await whileSettling(
        'a',
        () => outbox.remove('nothing'),
      );

      expect(removed, isFalse);
      expect(requests, ['a', 'b', 'c']);
      expect(report.isDrained, isTrue);
    });

    test('when the store fails the removal: the error is the call\'s, and '
        'the next flush sends the write', () async {
      store.failRemoveOf = 'b';
      final removal = store.holdRemovalOf('a');
      final flushing = outbox.flush();
      await store.removalCalled;
      final calling = outbox.remove('b');
      final failed = expectLater(calling, throwsStateError);
      await pumpEventQueue();
      removal.complete();

      final report = await flushing;
      await failed;

      // The flush left b to the call, and c behind it went out.
      expect(requests, ['a', 'c']);
      expect(report.waiting, 1);
      expect(await waiting(), ['b two']);

      final next = await outbox.flush();
      expect(requests, ['a', 'c', 'b']);
      expect(next.isDrained, isTrue);
    });
  });

  group('removeLane, called while the flush settles the write before', () {
    setUp(() async {
      await outbox.add('booking.create', {'id': 1}, id: 'a', lane: 'one');
      await outbox.add('booking.cancel', {'id': 2}, id: 'b', lane: 'two');
      await outbox.add('booking.note', {'id': 2}, id: 'c', lane: 'two');
      await outbox.add('booking.create', {'id': 3}, id: 'd', lane: 'three');
    });

    test('has no request made for any write of the lane', () async {
      final (report, removed) = await whileSettling(
        'a',
        () => outbox.removeLane('two'),
      );

      expect(requests, ['a', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'd']);
      expect([for (final entry in removed) entry.id], ['b', 'c']);
      expect(await waiting(), isEmpty);
    });

    test('for a lane the flush is not about leaves that flush alone', () async {
      final (report, removed) = await whileSettling(
        'b',
        () => outbox.removeLane('three'),
        flush: () => outbox.flush(lane: 'two'),
      );

      expect(requests, ['b', 'c']);
      expect([for (final entry in report.sent) entry.id], ['b', 'c']);
      expect([for (final entry in removed) entry.id], ['d']);
      expect(await waiting(), ['a one']);
    });

    test('a write added to the lane after the call is done is sent by the '
        'next flush', () async {
      await whileSettling('a', () => outbox.removeLane('two'));
      requests.clear();
      await outbox.add('booking.cancel', {'id': 2}, id: 'e', lane: 'two');

      final report = await outbox.flush();

      expect(requests, ['e']);
      expect(report.isDrained, isTrue);
    });
  });

  group('removeAll, called while the flush settles the write before', () {
    setUp(() async {
      await outbox.add('booking.create', {'id': 1}, id: 'a', lane: 'one');
      await outbox.add('booking.cancel', {'id': 2}, id: 'b', lane: 'two');
      await outbox.add('booking.note', {'id': 2}, id: 'c', lane: 'two');
      await outbox.add('booking.create', {'id': 3}, id: 'd', lane: 'three');
    });

    test('has the flush send nothing more', () async {
      final (report, removed) = await whileSettling('a', outbox.removeAll);

      expect(requests, ['a']);
      expect([for (final entry in report.sent) entry.id], ['a']);
      expect([for (final entry in removed) entry.id], ['b', 'c', 'd']);
      expect(await waiting(), isEmpty);
    });

    test('and the outbox sends again afterwards', () async {
      await whileSettling('a', outbox.removeAll);
      requests.clear();
      await outbox.add('booking.create', {'id': 4}, id: 'e');

      final report = await outbox.flush();

      expect(requests, ['e']);
      expect(report.isDrained, isTrue);
    });
  });

  group('a request that is on its way is not called back', () {
    test(
      'remove during the request: sent, and the call answers true',
      () async {
        await outbox.add('booking.cancel', {'id': 2}, id: 'b');
        final response = Completer<SendResult>();
        answer = (_) => response.future;
        final flushing = outbox.flush();
        await pumpEventQueue();
        expect(requests, ['b']);

        final removed = await outbox.remove('b');
        response.complete(const SendResult.done());
        final report = await flushing;

        expect(removed, isTrue);
        expect([for (final entry in report.sent) entry.id], ['b']);
        expect(await waiting(), isEmpty);
      },
    );
  });

  group('with FileOutboxStore', () {
    late Directory folder;

    setUp(() async {
      folder = await Directory.systemTemp.createTemp('write_outbox_take_back');
      outbox = outboxOn(FileOutboxStore(File('${folder.path}/outbox.json')));
      await outbox.add('booking.create', {'id': 1}, id: 'a', lane: 'one');
      await outbox.add('booking.cancel', {'id': 2}, id: 'b', lane: 'two');
    });

    tearDown(() => folder.delete(recursive: true));

    test('a write taken back while the file is written for the one before '
        'is not sent', () async {
      final (report, removed) = await whileSettling(
        'a',
        () => outbox.remove('b'),
      );

      expect(requests, ['a']);
      expect([for (final entry in report.sent) entry.id], ['a']);
      expect(removed, isTrue);
      expect(await waiting(), isEmpty);
    });

    test('removeAll at that moment leaves nothing for the flush', () async {
      await outbox.add('booking.note', {'id': 2}, id: 'c', lane: 'two');

      final (report, removed) = await whileSettling('a', outbox.removeAll);

      expect(requests, ['a']);
      expect(report.sent, hasLength(1));
      expect([for (final entry in removed) entry.id], ['b', 'c']);
      expect(await waiting(), isEmpty);
    });
  }, testOn: 'vm');
}

/// Passes every call on, can hold one removal back until the test lets it
/// go, and can fail the removal of one id.
final class _Watched implements OutboxStore {
  _Watched(this._inner);

  final OutboxStore _inner;
  String? _heldId;
  Completer<void>? _held;
  Completer<void> _called = Completer<void>();
  String? failRemoveOf;

  /// The removal of [id] waits until the returned completer completes.
  Completer<void> holdRemovalOf(String id) {
    _heldId = id;
    _called = Completer<void>();
    return _held = Completer<void>();
  }

  /// Completes when the removal that is held back has been asked for.
  Future<void> get removalCalled => _called.future;

  @override
  Future<List<OutboxEntry>> loadAll() => _inner.loadAll();

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) async {
    if (id == failRemoveOf) {
      failRemoveOf = null;
      throw StateError('disk full');
    }
    if (id == _heldId) {
      final held = _held!;
      _heldId = null;
      _called.complete();
      await held.future;
    }
    await _inner.remove(id);
  }
}

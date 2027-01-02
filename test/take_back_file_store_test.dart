@TestOn('vm')
library;

import 'dart:async';
import 'dart:io';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

// The app takes a write back during a flush, and the store is
// `FileOutboxStore` itself, with no stand-in in front of it: nothing holds
// a removal back, the file is simply still being written when the answer
// of the request in front comes in. `take_back_store_busy_test.dart` has
// the same calls with a store the test steers; here the only thing steered
// is the moment of that answer.
//
// After each flush a second store reads the file, the way the app does
// after a restart: what was taken back must be gone from the disk as well,
// and what is still waiting must be there.
void main() {
  late Directory folder;
  late File file;
  late Outbox outbox;
  late List<String> requests;
  late Completer<SendResult> first;
  late Completer<void> asked;

  Outbox outboxOn(OutboxStore store, {SendResult? forTheRest}) => Outbox(
    store: store,
    send: (entry) {
      requests.add(entry.id);
      if (entry.id != 'a') {
        return Future.value(forTheRest ?? const SendResult.done());
      }
      asked.complete();
      return first.future;
    },
    backoff: const Backoff(jitter: 0),
    random: Random(1),
  );

  Future<void> addFour() async {
    await outbox.add('booking.create', {'id': 1}, id: 'a', lane: 'one');
    await outbox.add('booking.cancel', {'id': 2}, id: 'b', lane: 'two');
    await outbox.add('booking.note', {'id': 2}, id: 'c', lane: 'two');
    await outbox.add('booking.create', {'id': 3}, id: 'd', lane: 'three');
  }

  setUp(() async {
    folder = await Directory.systemTemp.createTemp('write_outbox_take_back');
    file = File('${folder.path}/outbox.jsonl');
    requests = [];
    first = Completer<SendResult>();
    asked = Completer<void>();
    outbox = outboxOn(FileOutboxStore(file));
    await addFour();
  });

  tearDown(() => folder.delete(recursive: true));

  // What a store that opens the file now finds in it.
  Future<List<String>> onDisk() async => [
    for (final entry in await FileOutboxStore(file).loadAll()) entry.id,
  ];

  // Starts a flush, waits for the request for `a` - the store reads its
  // file on the way there, so no number of microtasks would do - has
  // [call] made while that request is on its way and answers that request
  // [turns] microtasks later - with 0 in the same breath, before the store
  // can have written anything.
  Future<(FlushReport, T)> whileTheFileIsWritten<T>(
    Future<T> Function() call, {
    int turns = 0,
    SendResult answer = const SendResult.done(),
  }) async {
    final flushing = outbox.flush();
    await asked.future;
    expect(requests, ['a']);
    final calling = call();
    // Listened to at once, so an error of the call is not an unhandled one.
    unawaited(calling.then<void>((_) {}, onError: (_) {}));
    for (var turn = 0; turn < turns; turn++) {
      await null;
    }
    first.complete(answer);
    final report = await flushing;
    return (report, await calling);
  }

  group('remove', () {
    test('the write is not sent, the ones behind it are, and the file is '
        'empty', () async {
      final (report, removed) = await whileTheFileIsWritten(
        () => outbox.remove('b'),
      );

      expect(removed, isTrue);
      expect(requests, ['a', 'c', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'c', 'd']);
      expect(report.dropped, isEmpty);
      expect(report.isDrained, isTrue);
      expect(await onDisk(), isEmpty);
    });

    test('writes that stay are counted without it and are in the file '
        'after a restart', () async {
      outbox = outboxOn(
        FileOutboxStore(file),
        forTheRest: const SendResult.retry('busy'),
      );

      final (report, removed) = await whileTheFileIsWritten(
        () => outbox.remove('b'),
      );

      expect(removed, isTrue);
      expect(requests, ['a', 'c', 'd']);
      expect([for (final entry in report.failed) entry.id], ['c', 'd']);
      expect(report.waiting, 2);
      expect(await onDisk(), ['c', 'd']);
    });

    test('a request that fails in front of it changes nothing for the '
        'write taken back', () async {
      final (report, removed) = await whileTheFileIsWritten(
        () => outbox.remove('b'),
        answer: const SendResult.retry('busy'),
      );

      expect(removed, isTrue);
      // Lane one waits behind a; the other lanes go on, without b.
      expect(requests, ['a', 'c', 'd']);
      expect([for (final entry in report.failed) entry.id], ['a']);
      expect(await onDisk(), ['a']);
    });

    test('the last write of the list can be taken back as well', () async {
      final (report, removed) = await whileTheFileIsWritten(
        () => outbox.remove('d'),
      );

      expect(removed, isTrue);
      expect(requests, ['a', 'b', 'c']);
      expect(report.isDrained, isTrue);
      expect(await onDisk(), isEmpty);
    });

    test('two writes taken back in one breath are both left out', () async {
      final (report, removed) = await whileTheFileIsWritten(
        () => Future.wait([outbox.remove('b'), outbox.remove('d')]),
      );

      expect(removed, [true, true]);
      expect(requests, ['a', 'c']);
      expect([for (final entry in report.sent) entry.id], ['a', 'c']);
      expect(await onDisk(), isEmpty);
    });

    // The answer of `a` comes in at a different point of the store's work
    // each time: before it read its list, and a few microtasks later.
    for (final turns in [1, 2, 3, 5, 8, 13]) {
      test('the same when the answer comes $turns microtasks after the '
          'call', () async {
        final (report, removed) = await whileTheFileIsWritten(
          () => outbox.remove('b'),
          turns: turns,
        );

        expect(removed, isTrue);
        expect(requests, ['a', 'c', 'd']);
        expect(report.isDrained, isTrue);
        expect(await onDisk(), isEmpty);
      });
    }

    test('the same when the answer comes after the file was written', () async {
      final flushing = outbox.flush();
      await asked.future;
      final removed = await outbox.remove('b');
      expect(await onDisk(), ['a', 'c', 'd']);
      first.complete(const SendResult.done());
      final report = await flushing;

      expect(removed, isTrue);
      expect(requests, ['a', 'c', 'd']);
      expect(report.isDrained, isTrue);
      expect(await onDisk(), isEmpty);
    });
  });

  group('the call comes after the answer', () {
    // Now the flush is ahead: it hands the store the removal of `a` and
    // goes on to the next write while the file is written. Which of the
    // two gets to a write first depends on the microtask the call is made
    // in. Whatever the order, the answer of the call and the requests have
    // to tell the same story, and the file too.
    Future<(FlushReport, T)> afterTheAnswer<T>(
      int turns,
      Future<T> Function() call,
    ) async {
      final flushing = outbox.flush();
      await asked.future;
      first.complete(const SendResult.done());
      for (var turn = 0; turn < turns; turn++) {
        await null;
      }
      final calling = call();
      unawaited(calling.then<void>((_) {}, onError: (_) {}));
      final report = await flushing;
      return (report, await calling);
    }

    // On the disks this ran on the call won every time - writing the file
    // takes longer than 40 microtasks - so the `false` arm is there for a
    // store that is faster, not because it was seen.
    for (final turns in [0, 1, 2, 3, 4, 5, 6, 8, 10, 12, 15, 20, 30, 40]) {
      test('remove, $turns microtasks later: `true` means no request was '
          'made', () async {
        final (report, removed) = await afterTheAnswer(
          turns,
          () => outbox.remove('b'),
        );
        final sent = [for (final entry in report.sent) entry.id];

        expect(requests, removed ? ['a', 'c', 'd'] : ['a', 'b', 'c', 'd']);
        expect(sent, requests);
        expect(report.isDrained, isTrue);
        expect(await onDisk(), isEmpty);
      });
    }

    for (final turns in [0, 3, 6, 9, 12, 15, 20, 30, 40]) {
      test('removeLane, $turns microtasks later: what it returns was not '
          'requested', () async {
        final (report, removed) = await afterTheAnswer(
          turns,
          () => outbox.removeLane('two'),
        );
        final taken = [for (final entry in removed) entry.id];

        expect(requests.toSet().intersection(taken.toSet()), isEmpty);
        expect({...requests, ...taken}, {'a', 'b', 'c', 'd'});
        expect([for (final entry in report.sent) entry.id], requests);
        expect(await onDisk(), isEmpty);
      });

      test('removeAll, $turns microtasks later: what it returns was not '
          'requested', () async {
        final (report, removed) = await afterTheAnswer(turns, outbox.removeAll);
        final taken = [for (final entry in removed) entry.id];

        expect(requests.toSet().intersection(taken.toSet()), isEmpty);
        expect({...requests, ...taken}, {'a', 'b', 'c', 'd'});
        expect([for (final entry in report.sent) entry.id], requests);
        expect(await onDisk(), isEmpty);
      });
    }
  });

  group('a removal the disk refuses', () {
    // `FileOutboxStore` writes to `<file>.tmp` first. A folder of that name
    // is a disk that cannot be written, for as long as it is there.
    late Directory inTheWay;

    setUp(() => inTheWay = Directory('${file.path}.tmp'));

    test('is the call\'s error; the write stays in the file and the flush '
        'sends it', () async {
      final flushing = outbox.flush();
      await asked.future;
      await inTheWay.create();

      await expectLater(
        outbox.remove('b'),
        throwsA(isA<FileSystemException>()),
      );
      expect(await onDisk(), ['a', 'b', 'c', 'd']);

      await inTheWay.delete();
      first.complete(const SendResult.done());
      final report = await flushing;

      // The call is over and took nothing, so b is the flush's to send.
      expect(requests, ['a', 'b', 'c', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'b', 'c', 'd']);
      expect(await onDisk(), isEmpty);
    });

    test('can be asked for again once the disk is back', () async {
      final flushing = outbox.flush();
      await asked.future;
      await inTheWay.create();
      await expectLater(
        outbox.remove('b'),
        throwsA(isA<FileSystemException>()),
      );
      await inTheWay.delete();

      final removed = outbox.remove('b');
      first.complete(const SendResult.done());
      final report = await flushing;

      expect(await removed, isTrue);
      expect(requests, ['a', 'c', 'd']);
      expect(report.isDrained, isTrue);
      expect(await onDisk(), isEmpty);
    });
  });

  group('removeLane', () {
    test('the flush sends nothing of the lane, and the file has none of '
        'it', () async {
      final (report, removed) = await whileTheFileIsWritten(
        () => outbox.removeLane('two'),
      );

      expect([for (final entry in removed) entry.id], ['b', 'c']);
      expect(requests, ['a', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'd']);
      expect(report.isDrained, isTrue);
      expect(await onDisk(), isEmpty);
    });

    test('the lane of the request that is on its way keeps that request '
        'and loses what is behind it', () async {
      await outbox.add('booking.note', {'id': 1}, id: 'e', lane: 'one');

      final (report, removed) = await whileTheFileIsWritten(
        () => outbox.removeLane('one'),
      );

      // a is in the list: its request was not called back, and the flush
      // reports it as sent.
      expect([for (final entry in removed) entry.id], ['a', 'e']);
      expect(requests, ['a', 'b', 'c', 'd']);
      expect([for (final entry in report.sent) entry.id], ['a', 'b', 'c', 'd']);
      expect(await onDisk(), isEmpty);
    });
  });

  group('removeAll', () {
    test('the flush sends nothing more and the file is empty', () async {
      final (report, removed) = await whileTheFileIsWritten(outbox.removeAll);

      expect([for (final entry in removed) entry.id], ['a', 'b', 'c', 'd']);
      expect(requests, ['a']);
      expect([for (final entry in report.sent) entry.id], ['a']);
      expect(report.waiting, 0);
      expect(await onDisk(), isEmpty);
    });

    test('a write added right after it is the only one in the file', () async {
      final flushing = outbox.flush();
      await asked.future;
      final removing = outbox.removeAll();
      final adding = outbox.add(
        'session.start',
        {'user': 2},
        id: 'n',
        lane: 'one',
      );
      first.complete(const SendResult.done());
      await flushing;
      await removing;
      await adding;

      // The flush that was running sends nothing after the call, so the
      // new write waits for the next one.
      expect(requests, ['a']);
      expect(await onDisk(), ['n']);
    });
  });
}

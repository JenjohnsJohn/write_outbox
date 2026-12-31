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

// What the app or a flush does to the outbox while an `add` with a coalesce
// hook, `dropExpired`, `remove` and the calls built on it, or the flush
// itself is waiting for the list of the store. The store here hands out
// the list as it was when the call began - what a database does that
// answers a read after a later write.
//
// The last three groups hold the first list of a call late: the one a
// flush, `removeAll` / `removeLane` and the drop of a refused lane go
// through write by write. Each of them asks the store again for every
// write, so a late first list costs nothing but the writes added while it
// was read.
void main() {
  final start = DateTime.utc(2026, 12, 26, 9);
  final later = start.add(const Duration(minutes: 10));
  late DateTime now;
  late _LateListStore store;
  late Outbox outbox;
  // What the sender was asked to send, and what it answers: `done` unless
  // a test puts its own answer here.
  late List<OutboxEntry> requests;
  late Future<SendResult> Function(OutboxEntry entry) answer;

  setUp(() {
    now = start;
    store = _LateListStore(InMemoryOutboxStore());
    requests = [];
    answer = (_) async => const SendResult.done();
    outbox = Outbox(
      store: store,
      send: (entry) {
        requests.add(entry);
        return answer(entry);
      },
      coalesce: mergeProfile,
      now: () => now,
      random: Random(1),
    );
  });

  // Starts [call], lets [meanwhile] run while [call] waits for a list that
  // was read before, and returns what [call] answered. The list that is
  // late is the first one [call] asks for, or the one after [skip] others.
  Future<T> readingLate<T>(
    Future<T> Function() call,
    Future<void> Function() meanwhile, {
    int skip = 0,
  }) async {
    final gate = store.holdNextList(skip: skip);
    final calling = call();
    await pumpEventQueue();
    await meanwhile();
    gate.complete();
    return calling;
  }

  Future<List<String>> waiting() async => [
    for (final entry in await outbox.pending())
      '${entry.id} ${entry.type} ${entry.lane} ${entry.payload}',
  ];

  group('an add that reads the list while the app', () {
    test('replaces the waiting write by its id merges into the new '
        'payload', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('profile.update', {'name': 'B'}, id: 'p'),
      );

      expect(added.id, 'p');
      expect(added.payload, {'name': 'B', 'city': 'X'});
      expect(await waiting(), ['p profile.update default {name: B, city: X}']);
    });

    test('replaces the waiting write by one of another type leaves that '
        'one as it is', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('profile.delete', const {}, id: 'p'),
      );

      expect(added.id, isNot('p'));
      expect(await waiting(), [
        'p profile.delete default {}',
        '${added.id} profile.update default {city: X}',
      ]);
    });

    test('moves the waiting write to another lane by its id does not move '
        'it back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add(
          'profile.update',
          {'name': 'B'},
          id: 'p',
          lane: 'other',
          expiresAt: later,
        ),
      );

      expect(added.id, isNot('p'));
      expect(await waiting(), [
        'p profile.update other {name: B}',
        '${added.id} profile.update default {city: X}',
      ]);
      expect((await outbox.pending(lane: 'other')).single.expiresAt, later);
    });

    test('takes the waiting write back does not bring it back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      late bool removed;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async => removed = await outbox.remove('p'),
      );

      expect(removed, isTrue);
      expect(added.id, isNot('p'));
      expect(added.payload, {'city': 'X'});
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('takes the lane back does not bring a write of it back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      late List<OutboxEntry> removed;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async => removed = await outbox.removeLane(OutboxEntry.defaultLane),
      );

      expect([for (final entry in removed) entry.id], ['p']);
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('takes every write back does not bring one back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      late List<OutboxEntry> removed;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async => removed = await outbox.removeAll(),
      );

      expect([for (final entry in removed) entry.id], ['p']);
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('has the old writes dropped does not bring one back', () async {
      await outbox.add(
        'profile.update',
        {'name': 'A'},
        id: 'p',
        expiresAt: later,
      );
      late List<DroppedEntry> dropped;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}, expiresAt: later),
        () async {
          now = later;
          dropped = await outbox.dropExpired();
        },
      );

      expect([for (final entry in dropped) entry.entry.id], ['p']);
      expect(added.id, isNot('p'));
      expect(await waiting(), ['${added.id} profile.update default {city: X}']);
    });

    test('adds a write of another type behind the waiting one goes behind '
        'that write', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('profile.delete', const {}, id: 'q'),
      );

      expect(await waiting(), [
        'p profile.update default {name: A}',
        'q profile.delete default {}',
        '${added.id} profile.update default {city: X}',
      ]);
    });

    test('adds to another lane still merges', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () => outbox.add('order.create', {'n': 1}, id: 'o', lane: 'orders'),
      );

      expect(added.id, 'p');
      expect(await waiting(), [
        'p profile.update default {name: A, city: X}',
        'o order.create orders {n: 1}',
      ]);
    });

    test('does nothing merges as before, with one read of the '
        'store', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p');
      final reads = store.reads;

      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}),
        () async {},
      );

      expect(added.id, 'p');
      expect(store.reads - reads, 1);
      expect(await waiting(), ['p profile.update default {name: A, city: X}']);
    });
  });

  group('dropExpired that reads the list while the app', () {
    test('takes an old write back does not report it', () async {
      await outbox.add(
        'booking.late',
        {'minutes': 10},
        id: 'l',
        expiresAt: later,
      );
      now = later;
      late bool removed;

      final dropped = await readingLate(
        outbox.dropExpired,
        () async => removed = await outbox.remove('l'),
      );

      expect(removed, isTrue);
      expect(dropped, isEmpty);
      expect(await outbox.pending(), isEmpty);
    });

    test('takes every write back reports none of them', () async {
      await outbox.add(
        'booking.late',
        {'minutes': 10},
        id: 'l',
        expiresAt: later,
      );
      await outbox.add(
        'booking.note',
        {'text': 'x'},
        id: 'n',
        expiresAt: later,
      );
      now = later;
      late List<OutboxEntry> removed;

      final dropped = await readingLate(
        outbox.dropExpired,
        () async => removed = await outbox.removeAll(),
      );

      expect([for (final entry in removed) entry.id], ['l', 'n']);
      expect(dropped, isEmpty);
    });

    test('merges a write into an old one reports the merged '
        'payload', () async {
      await outbox.add(
        'profile.update',
        {'name': 'A'},
        id: 'p',
        expiresAt: later,
      );
      now = later;

      final dropped = await readingLate(
        outbox.dropExpired,
        () => outbox.add('profile.update', {'city': 'X'}, expiresAt: later),
      );

      expect(dropped.single.entry.payload, {'name': 'A', 'city': 'X'});
      expect(await outbox.pending(), isEmpty);
    });

    test('adds a write that is too old already drops that one as '
        'well', () async {
      await outbox.add(
        'profile.update',
        {'name': 'A'},
        id: 'p',
        expiresAt: later,
      );
      now = later;
      late OutboxEntry added;

      final dropped = await readingLate(
        outbox.dropExpired,
        () async => added = await outbox.add('booking.late', {
          'minutes': 10,
        }, expiresAt: later),
      );

      expect([for (final entry in dropped) entry.entry.id], ['p', added.id]);
      expect(await outbox.pending(), isEmpty);
    });

    test('takes another write back still reports the old one, '
        'once', () async {
      await outbox.add(
        'booking.late',
        {'minutes': 10},
        id: 'l',
        expiresAt: later,
      );
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      now = later;
      final events = <void>[];
      final listening = outbox.changes.listen(events.add);

      final dropped = await readingLate(
        outbox.dropExpired,
        () => outbox.remove('n'),
      );
      await pumpEventQueue();
      await listening.cancel();

      expect([for (final entry in dropped) entry.entry.id], ['l']);
      expect(dropped.single.expired, isTrue);
      // One for the write that was taken back, one for the dropped one.
      expect(events, hasLength(2));
      expect(await outbox.pending(), isEmpty);
    });
  });

  group('a remove that reads the list while', () {
    test('a flush runs has no request made for the write and answers '
        'true', () async {
      await outbox.add('booking.cancel', {'id': 42}, id: 'c');
      late FlushReport report;
      final events = <void>[];
      final listening = outbox.changes.listen(events.add);

      final removed = await readingLate(
        () => outbox.remove('c'),
        () async => report = await outbox.flush(),
      );
      await pumpEventQueue();
      await listening.cancel();

      // The app asked first: the flush leaves the write to the call.
      expect(requests, isEmpty);
      expect(report.sent, isEmpty);
      expect(removed, isTrue);
      // Still in the store when the flush counted.
      expect(report.waiting, 1);
      expect(events, hasLength(1));
      expect(await outbox.pending(), isEmpty);
    });

    test('a flush runs does not hold back the write behind it', () async {
      await outbox.add('booking.cancel', {'id': 42}, id: 'c');
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      late FlushReport report;

      final removed = await readingLate(
        () => outbox.remove('c'),
        () async => report = await outbox.flush(),
      );

      expect([for (final request in requests) request.id], ['n']);
      expect([for (final entry in report.sent) entry.id], ['n']);
      expect(removed, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('the app replaces the write by its id takes the new one', () async {
      await outbox.add('booking.note', {'text': 'old'}, id: 'n');

      final removed = await readingLate(
        () => outbox.removeAll(),
        () => outbox.add('booking.note', {'text': 'new'}, id: 'n'),
        skip: 1,
      );

      expect(removed.single.payload, {'text': 'new'});
      expect(await outbox.pending(), isEmpty);
    });

    test('the app moves the write to another lane by its id leaves it '
        'there', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');

      final removed = await readingLate(
        () => outbox.removeLane('a'),
        () => outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'b'),
        skip: 1,
      );

      expect(removed, isEmpty);
      expect(await waiting(), ['n booking.note b {text: x}']);
    });

    test('the app moves the write to another lane and a flush runs lets '
        'that flush send it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');
      late FlushReport report;

      final removed = await readingLate(() => outbox.removeLane('a'), () async {
        await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'b');
        report = await outbox.flush(lane: 'b');
      }, skip: 1);

      // The call is about lane a; the write is no longer there.
      expect(removed, isEmpty);
      expect(report.sent.single.lane, 'b');
      expect(await outbox.pending(), isEmpty);
    });

    test('a flush sends the write and the app moves it to another lane '
        'keeps the moved write', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');
      final response = Completer<SendResult>();
      answer = (_) => response.future;
      // The request is on its way before the lane is emptied: a flush
      // that started later would leave the write to that call.
      final flushing = outbox.flush();
      await pumpEventQueue();
      expect(requests, hasLength(1));

      final removed = await readingLate(
        () => outbox.removeLane('a'),
        () => outbox.add('booking.note', {'text': 'y'}, id: 'n', lane: 'b'),
      );
      response.complete(const SendResult.done());
      final report = await flushing;

      // The answer belongs to the write as it was; the one in lane b has
      // not been sent and is not the call's to take.
      expect(removed, isEmpty);
      expect(report.sent, isEmpty);
      expect(await waiting(), ['n booking.note b {text: y}']);
    });

    test('the request of that write fails takes it back and has no '
        'failed attempt reported', () async {
      await outbox.add('booking.cancel', {'id': 42}, id: 'c');
      final response = Completer<SendResult>();
      answer = (_) => response.future;
      final flushing = outbox.flush();
      await pumpEventQueue();
      late FlushReport report;

      final removed = await readingLate(() => outbox.remove('c'), () async {
        response.complete(const SendResult.retry('timeout'));
        report = await flushing;
      });

      expect(removed, isTrue);
      expect(report.failed, isEmpty);
      expect(await outbox.pending(), isEmpty);
    });

    test('the app takes the same write back answers true once', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      late bool second;

      final first = await readingLate(
        () => outbox.remove('n'),
        () async => second = await outbox.remove('n'),
      );

      expect([first, second], [false, true]);
    });

    test('nothing happens reads the store once', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      final reads = store.reads;

      final removed = await readingLate(() => outbox.remove('n'), () async {});

      expect(removed, isTrue);
      expect(store.reads - reads, 1);
    });
  });

  group('a flush that reads a write while the app', () {
    // A flush reads the list, then the write it is about to send.
    test('replaces it by its id sends the new payload', () async {
      await outbox.add('booking.note', {'text': 'old'}, id: 'n');

      final report = await readingLate(
        outbox.flush,
        () => outbox.add('booking.note', {'text': 'new'}, id: 'n'),
        skip: 1,
      );

      expect(
        [for (final entry in requests) entry.payload],
        [
          {'text': 'new'},
        ],
      );
      expect(report.sent.single.payload, {'text': 'new'});
      expect(await outbox.pending(), isEmpty);
    });

    test('takes it back makes no request', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      late bool removed;

      final report = await readingLate(
        outbox.flush,
        () async => removed = await outbox.remove('n'),
        skip: 1,
      );

      expect(removed, isTrue);
      expect(requests, isEmpty);
      expect(report.sent, isEmpty);
    });

    test('moves it to another lane by its id leaves it to a flush of '
        'that lane', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');

      final report = await readingLate(
        () => outbox.flush(lane: 'a'),
        () => outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'b'),
        skip: 1,
      );

      expect(requests, isEmpty);
      expect(report.waiting, 1);
      expect(await waiting(), ['n booking.note b {text: x}']);
    });

    test('lets a write get too old drops it without a request', () async {
      await outbox.add('booking.late', {'minutes': 10}, id: 'l');

      final report = await readingLate(outbox.flush, () async {
        await outbox.add(
          'booking.late',
          {'minutes': 10},
          id: 'l',
          expiresAt: later,
        );
        now = later;
      }, skip: 1);

      expect(requests, isEmpty);
      expect(report.dropped.single.expired, isTrue);
    });

    test('does nothing reads the store three times for one write', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      final reads = store.reads;

      await readingLate(outbox.flush, () async {}, skip: 1);

      // The list, the write before its request, the count at the end.
      expect(store.reads - reads, 3);
      expect(requests, hasLength(1));
    });
  });

  group('a flush that counts what is left while the app', () {
    test('adds a write counts it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');

      final report = await readingLate(
        outbox.flush,
        () => outbox.add('booking.note', {'text': 'y'}, id: 'm'),
        skip: 2,
      );

      expect([for (final entry in report.sent) entry.id], ['n']);
      expect(report.waiting, 1);
      expect(report.isDrained, isFalse);
    });

    test('takes a write back does not count it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');
      await outbox.add('booking.note', {'text': 'y'}, id: 'm', lane: 'b');

      final report = await readingLate(
        () => outbox.flush(lane: 'a'),
        () => outbox.remove('m'),
        skip: 2,
      );

      expect(report.waiting, 0);
      expect(report.isDrained, isTrue);
    });
  });

  group('a flush that reads its list while the app', () {
    test('adds a write leaves it to the next flush and counts it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');

      final report = await readingLate(
        outbox.flush,
        () => outbox.add('booking.note', {'text': 'y'}, id: 'm'),
      );

      expect([for (final entry in requests) entry.id], ['n']);
      expect(report.waiting, 1);
      expect(await waiting(), ['m booking.note default {text: y}']);

      await outbox.flush();
      expect([for (final entry in requests) entry.id], ['n', 'm']);
    });

    test('takes a write back makes no request for it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      await outbox.add('booking.note', {'text': 'y'}, id: 'm');

      final report = await readingLate(outbox.flush, () => outbox.remove('n'));

      expect([for (final entry in requests) entry.id], ['m']);
      expect([for (final entry in report.sent) entry.id], ['m']);
      expect(report.isDrained, isTrue);
    });

    test('replaces a write by its id sends the new payload', () async {
      await outbox.add('booking.note', {'text': 'old'}, id: 'n');

      final report = await readingLate(
        outbox.flush,
        () => outbox.add('booking.note', {'text': 'new'}, id: 'n'),
      );

      expect(requests.single.payload, {'text': 'new'});
      expect(report.sent.single.payload, {'text': 'new'});
      expect(await outbox.pending(), isEmpty);
    });

    test('moves a write out of the lane that is flushed does not send '
        'it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');

      final report = await readingLate(
        () => outbox.flush(lane: 'a'),
        () => outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'b'),
      );

      expect(requests, isEmpty);
      expect(report.waiting, 1);
      expect(await waiting(), ['n booking.note b {text: x}']);
    });
  });

  group('a removeAll or removeLane that reads its list while the app', () {
    test('adds a write leaves that write in the outbox', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');

      final removed = await readingLate(
        outbox.removeAll,
        () => outbox.add('booking.note', {'text': 'y'}, id: 'm'),
      );

      // What the doc comment of removeAll says: await the call before the
      // app adds again.
      expect([for (final entry in removed) entry.id], ['n']);
      expect(await waiting(), ['m booking.note default {text: y}']);
    });

    test('adds a write to the lane leaves that write in the lane', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');

      final removed = await readingLate(
        () => outbox.removeLane('a'),
        () => outbox.add('booking.note', {'text': 'y'}, id: 'm', lane: 'a'),
      );

      expect([for (final entry in removed) entry.id], ['n']);
      expect(await waiting(), ['m booking.note a {text: y}']);
    });

    test('takes a write back lists it once, in the call that took '
        'it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n');
      await outbox.add('booking.note', {'text': 'y'}, id: 'm');
      late bool single;

      final removed = await readingLate(
        outbox.removeAll,
        () async => single = await outbox.remove('n'),
      );

      expect(single, isTrue);
      expect([for (final entry in removed) entry.id], ['m']);
      expect(await outbox.pending(), isEmpty);
    });

    test('replaces a write by its id returns the new payload', () async {
      await outbox.add('booking.note', {'text': 'old'}, id: 'n');

      final removed = await readingLate(
        outbox.removeAll,
        () => outbox.add('booking.note', {'text': 'new'}, id: 'n'),
      );

      expect(removed.single.payload, {'text': 'new'});
      expect(await outbox.pending(), isEmpty);
    });

    test('moves a write into the lane does not take it', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'b');

      final removed = await readingLate(
        () => outbox.removeLane('a'),
        () => outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a'),
      );

      // The list had it in lane b, so the call never asked for it.
      expect(removed, isEmpty);
      expect(await waiting(), ['n booking.note a {text: x}']);
    });

    test('moves a write out of the lane leaves it where it is', () async {
      await outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'a');

      final removed = await readingLate(
        () => outbox.removeLane('a'),
        () => outbox.add('booking.note', {'text': 'x'}, id: 'n', lane: 'b'),
      );

      expect(removed, isEmpty);
      expect(await waiting(), ['n booking.note b {text: x}']);
    });
  });

  group('the drop of a refused lane that reads its list while the app', () {
    const lane = 'booking:42';

    // A booking the backend refuses, with two notes behind it. The flush
    // reads the list and the booking before its request; the third read is
    // the list of the lane drop.
    setUp(() async {
      await outbox.add('booking.create', {'slot': 1}, id: 'h', lane: lane);
      await outbox.add('booking.note', {'text': 'a'}, id: 'n1', lane: lane);
      await outbox.add('booking.note', {'text': 'b'}, id: 'n2', lane: lane);
      answer = (entry) async => entry.type == 'booking.create'
          ? const SendResult.discardLane('slot taken')
          : const SendResult.done();
    });

    List<String> dropped(FlushReport report) => [
      for (final drop in report.dropped)
        '${drop.entry.id} ${drop.entry.payload} ${drop.behind}',
    ];

    test('does nothing drops the booking and both notes', () async {
      final report = await readingLate(outbox.flush, () async {}, skip: 2);

      expect(dropped(report), [
        'h {slot: 1} null',
        'n1 {text: a} h',
        'n2 {text: b} h',
      ]);
      expect([for (final entry in requests) entry.id], ['h']);
      expect(report.isDrained, isTrue);
    });

    test('takes a note back does not report that note', () async {
      late bool removed;

      final report = await readingLate(
        outbox.flush,
        () async => removed = await outbox.remove('n1'),
        skip: 2,
      );

      expect(removed, isTrue);
      expect(dropped(report), ['h {slot: 1} null', 'n2 {text: b} h']);
      expect(await outbox.pending(), isEmpty);
    });

    test('replaces a note by its id reports the new text', () async {
      final report = await readingLate(
        outbox.flush,
        () => outbox.add('booking.note', {'text': 'c'}, id: 'n1', lane: lane),
        skip: 2,
      );

      expect(dropped(report), [
        'h {slot: 1} null',
        'n1 {text: c} h',
        'n2 {text: b} h',
      ]);
      expect([for (final entry in requests) entry.id], ['h']);
      expect(await outbox.pending(), isEmpty);
    });

    test('moves a note to another lane by its id sends it from '
        'there', () async {
      final report = await readingLate(
        outbox.flush,
        () => outbox.add('booking.note', {'text': 'a'}, id: 'n1', lane: 'x'),
        skip: 2,
      );

      expect(dropped(report), ['h {slot: 1} null', 'n2 {text: b} h']);
      expect([for (final entry in requests) entry.id], ['h', 'n1']);
      expect(report.sent.single.lane, 'x');
    });

    test('adds a note to the lane keeps that note, which is sent by the '
        'next flush', () async {
      final report = await readingLate(
        outbox.flush,
        () => outbox.add('booking.note', {'text': 'c'}, id: 'n3', lane: lane),
        skip: 2,
      );

      expect(dropped(report), [
        'h {slot: 1} null',
        'n1 {text: a} h',
        'n2 {text: b} h',
      ]);
      expect(report.waiting, 1);
      expect(await waiting(), ['n3 booking.note $lane {text: c}']);

      await outbox.flush();
      expect([for (final entry in requests) entry.id], ['h', 'n3']);
    });

    test('merges into a note of the lane does not bring the note '
        'back', () async {
      await outbox.add('profile.update', {'name': 'A'}, id: 'p', lane: lane);
      late FlushReport report;

      // The other way round: the add waits for its list and the whole
      // flush, with the lane drop, runs meanwhile.
      final added = await readingLate(
        () => outbox.add('profile.update', {'city': 'X'}, lane: lane),
        () async => report = await outbox.flush(),
      );

      expect(dropped(report).last, 'p {name: A} h');
      expect(added.id, isNot('p'));
      expect(added.payload, {'city': 'X'});
      expect(await waiting(), ['${added.id} profile.update $lane {city: X}']);
    });
  });
}

/// A store that can hand out one list late: read when `loadAll` was
/// called, returned when the gate completes.
final class _LateListStore implements OutboxStore {
  _LateListStore(this._inner);

  final OutboxStore _inner;
  Completer<void>? _gate;
  int _skip = 0;

  /// How often `loadAll` was called.
  int reads = 0;

  /// The next `loadAll`, or the one after [skip] others, waits for the
  /// returned completer; the ones before and after it answer at once.
  Completer<void> holdNextList({int skip = 0}) {
    _skip = skip;
    return _gate = Completer<void>();
  }

  @override
  Future<List<OutboxEntry>> loadAll() async {
    reads++;
    Completer<void>? gate;
    if (_gate != null && _skip-- == 0) {
      gate = _gate;
      _gate = null;
    }
    final entries = await _inner.loadAll();
    await gate?.future;
    return entries;
  }

  @override
  Future<void> put(OutboxEntry entry) => _inner.put(entry);

  @override
  Future<void> remove(String id) => _inner.remove(id);
}

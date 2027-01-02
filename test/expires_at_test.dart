import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  final start = DateTime.utc(2026, 12, 8, 9);
  final tenPast = start.add(const Duration(minutes: 10));
  late DateTime now;
  late InMemoryOutboxStore store;
  late List<String> requests;

  // Waits of exactly 2 s, 4 s, 8 s ... so the tests can name the instant.
  const backoff = Backoff(
    initial: Duration(seconds: 2),
    max: Duration(minutes: 1),
    jitter: 0,
  );

  Outbox outboxWith(
    FutureOr<SendResult> Function(OutboxEntry entry) send, {
    int maxAttempts = 8,
    OutboxCoalescer? coalesce,
  }) => Outbox(
    store: store,
    send: (entry) async {
      requests.add(entry.type);
      return send(entry);
    },
    coalesce: coalesce,
    backoff: backoff,
    maxAttempts: maxAttempts,
    now: () => now,
    random: Random(1),
  );

  setUp(() {
    now = start;
    store = InMemoryOutboxStore();
    requests = [];
  });

  group('OutboxEntry.expiresAt', () {
    OutboxEntry entry({DateTime? expiresAt}) => OutboxEntry(
      id: 'a',
      type: 't',
      payload: const {},
      createdAt: start,
      expiresAt: expiresAt,
    );

    test('is null unless given, and such a write never gets too old', () {
      expect(entry().expiresAt, isNull);
      expect(entry().isExpiredAt(DateTime.utc(2100)), isFalse);
    });

    test('isExpiredAt is false before the time, true at it and after', () {
      final late = entry(expiresAt: tenPast);

      expect(
        late.isExpiredAt(tenPast.subtract(const Duration(microseconds: 1))),
        isFalse,
      );
      expect(late.isExpiredAt(tenPast), isTrue);
      expect(late.isExpiredAt(tenPast.add(const Duration(days: 1))), isTrue);
    });

    test('isExpiredAt compares the instant, not the time zone', () {
      final late = entry(expiresAt: tenPast);

      expect(late.isExpiredAt(tenPast.toLocal()), isTrue);
      expect(
        late.isExpiredAt(
          tenPast.toLocal().subtract(const Duration(seconds: 1)),
        ),
        isFalse,
      );
    });

    test('is written to JSON in UTC and read back', () {
      final json = entry(expiresAt: tenPast.toLocal()).toJson();

      expect(json['expiresAt'], '2026-12-08T09:10:00.000Z');
      expect(OutboxEntry.fromJson(json).expiresAt, tenPast);
    });

    test('is null in JSON when the write has none', () {
      final json = entry().toJson();

      expect(json.containsKey('expiresAt'), isTrue);
      expect(json['expiresAt'], isNull);
      expect(OutboxEntry.fromJson(json).expiresAt, isNull);
    });

    test('JSON without the key, as older versions wrote it, has none', () {
      final json = entry(expiresAt: tenPast).toJson()..remove('expiresAt');

      expect(OutboxEntry.fromJson(json).expiresAt, isNull);
    });

    test('JSON with something else than a string is refused', () {
      final json = entry().toJson()..['expiresAt'] = 1234;

      expect(() => OutboxEntry.fromJson(json), throwsFormatException);
    });

    test('stays after a failed attempt', () {
      final kept = entry(
        expiresAt: tenPast,
      ).afterFailedAttempt(nextAttemptAt: start, error: 'no');

      expect(kept.expiresAt, tenPast);
    });
  });

  group('add with expiresAt', () {
    test('saves the time in UTC', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      final added = await outbox.add(
        'late',
        const {},
        expiresAt: tenPast.toLocal(),
      );

      expect(added.expiresAt, tenPast);
      expect(added.expiresAt!.isUtc, isTrue);
      expect((await outbox.pending()).single.expiresAt, tenPast);
    });

    test('saves none when none is given', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      await outbox.add('edit', const {});

      expect((await outbox.pending()).single.expiresAt, isNull);
    });

    test('replacing a write by its id replaces the time', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, id: 'w', expiresAt: tenPast);

      await outbox.add(
        'late',
        const {},
        id: 'w',
        expiresAt: tenPast.add(const Duration(hours: 1)),
      );

      expect(
        (await outbox.pending()).single.expiresAt,
        tenPast.add(const Duration(hours: 1)),
      );
    });

    test('replacing a write without a time takes the time away', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, id: 'w', expiresAt: tenPast);

      await outbox.add('late', const {}, id: 'w');
      now = tenPast.add(const Duration(hours: 1));
      final report = await outbox.flush();

      expect(report.sent.single.id, 'w');
      expect(report.dropped, isEmpty);
    });

    test('takes a time that has already come; the flush drops it', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      await outbox.add('late', const {}, expiresAt: start);
      final report = await outbox.flush();

      expect(requests, isEmpty);
      expect(report.dropped.single.expired, isTrue);
    });
  });

  group('flush and a write that has an expiresAt', () {
    test('sends it while the time has not come', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      final added = await outbox.add('late', const {}, expiresAt: tenPast);

      now = tenPast.subtract(const Duration(microseconds: 1));
      final report = await outbox.flush();

      expect(requests, ['late']);
      expect(report.sent.single.id, added.id);
      expect(report.dropped, isEmpty);
    });

    test('drops it without a request at that time', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      final added = await outbox.add('late', const {
        'minutes': 10,
      }, expiresAt: tenPast);

      now = tenPast;
      final report = await outbox.flush();

      expect(requests, isEmpty);
      expect(report.sent, isEmpty);
      expect(report.failed, isEmpty);
      final dropped = report.dropped.single;
      expect(dropped.expired, isTrue);
      expect(dropped.entry.id, added.id);
      expect(dropped.entry.payload, {'minutes': 10});
      expect(dropped.reason, 'Expired at 2026-12-08T09:10:00.000Z');
      expect(report.waiting, 0);
      expect(report.isDrained, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('drops it later as well', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, expiresAt: tenPast);

      now = tenPast.add(const Duration(days: 3));
      final report = await outbox.flush();

      expect(requests, isEmpty);
      expect(report.dropped.single.expired, isTrue);
    });

    test('keeps it in pending until a flush runs', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, expiresAt: tenPast);

      now = tenPast.add(const Duration(hours: 1));

      final waiting = (await outbox.pending()).single;
      expect(waiting.isExpiredAt(now), isTrue);
    });

    test('fires changes once for a write it drops', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, expiresAt: tenPast);
      await pumpEventQueue();
      var events = 0;
      outbox.changes.listen((_) => events++);

      now = tenPast;
      await outbox.flush();
      await pumpEventQueue();

      expect(events, 1);
    });

    test('sends the next write of the lane in the same flush', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
      final edit = await outbox.add('edit', const {}, lane: 'x');

      now = tenPast;
      final report = await outbox.flush();

      expect(requests, ['edit']);
      expect(report.sent.single.id, edit.id);
      expect(report.dropped.single.entry.type, 'late');
    });

    test('leaves the writes without a time and the later ones', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('edit', const {}, lane: 'x');
      await outbox.add('late', const {}, lane: 'y', expiresAt: tenPast);
      await outbox.add(
        'later',
        const {},
        lane: 'z',
        expiresAt: tenPast.add(const Duration(seconds: 1)),
      );

      now = tenPast;
      final report = await outbox.flush();

      expect(requests, ['edit', 'later']);
      expect(report.dropped.single.entry.type, 'late');
    });

    test('drops it although it waits after a failed attempt, and the lane '
        'goes on', () async {
      var fail = true;
      final outbox = outboxWith(
        (entry) => fail && entry.type == 'late'
            ? const SendResult.retryAfter(Duration(hours: 1), 'HTTP 503')
            : const SendResult.done(),
      );
      await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
      final edit = await outbox.add('edit', const {}, lane: 'x');
      await outbox.flush();
      expect(requests, ['late']);
      requests.clear();
      fail = false;

      now = tenPast;
      final report = await outbox.flush();

      expect(requests, ['edit']);
      final dropped = report.dropped.single;
      expect(dropped.expired, isTrue);
      expect(dropped.entry.type, 'late');
      expect(dropped.entry.attempts, 1);
      expect(dropped.entry.lastError, 'HTTP 503');
      expect(report.sent.single.id, edit.id);
      expect(report.isDrained, isTrue);
    });

    test('drops it behind a write that waits, and nothing else of that '
        'lane', () async {
      final outbox = outboxWith((_) => const SendResult.retry('HTTP 500'));
      final first = await outbox.add('edit', const {}, lane: 'x');
      await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
      final last = await outbox.add('edit', const {}, lane: 'x');
      await outbox.flush();
      expect(requests, ['edit']);
      requests.clear();

      // The first write waits 2 s; the second is too old by now.
      now = tenPast;
      await outbox.flush();
      requests.clear();
      now = now.add(const Duration(seconds: 1));
      final report = await outbox.flush();

      expect(requests, isEmpty);
      expect(report.dropped, isEmpty);
      expect(
        [for (final entry in await outbox.pending()) entry.id],
        [first.id, last.id],
      );
    });

    test(
      'names it in the flush that finds it behind a waiting write',
      () async {
        final outbox = outboxWith((_) => const SendResult.retry('HTTP 500'));
        await outbox.add('edit', const {}, lane: 'x');
        await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
        now = tenPast.subtract(const Duration(seconds: 1));
        await outbox.flush();
        requests.clear();

        // One second later the first write still waits (2 s).
        now = tenPast;
        final report = await outbox.flush();

        expect(requests, isEmpty);
        expect(report.failed, isEmpty);
        expect(report.dropped.single.entry.type, 'late');
        expect(report.dropped.single.expired, isTrue);
        expect(report.waiting, 1);
      },
    );

    test('with retryNow does not send it either', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, expiresAt: tenPast);

      now = tenPast;
      final report = await outbox.flush(retryNow: true);

      expect(requests, isEmpty);
      expect(report.dropped.single.expired, isTrue);
    });

    test('offline: dropped without a request, then the flush stops at the '
        'first write it tries', () async {
      final outbox = outboxWith((_) => const SendResult.unreachable('offline'));
      await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
      await outbox.add('edit', const {}, lane: 'y');
      await outbox.add('late2', const {}, lane: 'z', expiresAt: tenPast);

      now = tenPast;
      final report = await outbox.flush();

      expect(requests, ['edit']);
      expect(report.unreachable, isTrue);
      expect(report.dropped.single.entry.type, 'late');
      // The flush has not looked behind the write it stopped at.
      expect(
        [for (final entry in await outbox.pending()) entry.type],
        ['edit', 'late2'],
      );
    });

    test('a request that started before the time counts as usual', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      final added = await outbox.add('late', const {}, expiresAt: tenPast);

      final flushing = outbox.flush();
      await pumpEventQueue();
      now = tenPast.add(const Duration(minutes: 1));
      answer.complete(const SendResult.done());
      final report = await flushing;

      expect(report.sent.single.id, added.id);
      expect(report.dropped, isEmpty);
    });

    test('a failed attempt that ended after the time is kept, and the next '
        'flush drops it', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      await outbox.add('late', const {}, expiresAt: tenPast);

      final flushing = outbox.flush();
      await pumpEventQueue();
      now = tenPast;
      answer.complete(const SendResult.retry('timeout'));
      final first = await flushing;
      final second = await outbox.flush();

      expect(first.failed.single.attempts, 1);
      expect(first.dropped, isEmpty);
      expect(requests, ['late']);
      expect(second.dropped.single.expired, isTrue);
      expect(second.dropped.single.entry.lastError, 'timeout');
    });

    test('a write that lost its time while the flush was busy waits behind '
        'the failed one', () async {
      final answer = Completer<SendResult>();
      final outbox = outboxWith((_) => answer.future);
      await outbox.add('edit', const {}, lane: 'x');
      await outbox.add(
        'late',
        const {},
        lane: 'x',
        id: 'w',
        expiresAt: tenPast,
      );

      now = tenPast;
      final flushing = outbox.flush();
      await pumpEventQueue();
      // The list the flush works from still has the write with its time.
      await outbox.add('late', const {'again': true}, lane: 'x', id: 'w');
      answer.complete(const SendResult.retry('HTTP 500'));
      final report = await flushing;

      expect(requests, ['edit']);
      expect(report.dropped, isEmpty);
      expect(report.sent, isEmpty);
      expect(report.waiting, 2);
    });

    test('a write that is given up or refused is not called expired', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'bad'
            ? const SendResult.discard('HTTP 422')
            : const SendResult.retry('HTTP 500'),
        maxAttempts: 1,
      );
      await outbox.add('bad', const {}, lane: 'x', expiresAt: tenPast);
      await outbox.add('edit', const {}, lane: 'y', expiresAt: tenPast);

      final report = await outbox.flush();

      expect(report.dropped, hasLength(2));
      expect(report.dropped.every((dropped) => !dropped.expired), isTrue);
    });

    test('DroppedEntry is not expired unless said so', () {
      final entry = OutboxEntry(
        id: 'a',
        type: 't',
        payload: const {},
        createdAt: start,
      );

      expect(DroppedEntry(entry, 'no').expired, isFalse);
      expect(DroppedEntry(entry, 'old', expired: true).expired, isTrue);
    });
  });

  group('nextDue and a write that has an expiresAt', () {
    test('is now for a write that has not been tried', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('late', const {}, expiresAt: tenPast);

      expect(await outbox.nextDue(), start);
    });

    test('is the waiting time when the write is still good then', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('late', const {}, expiresAt: tenPast);
      await outbox.flush();

      expect(await outbox.nextDue(), start.add(const Duration(seconds: 2)));
    });

    test('is the expiresAt when that comes before the waiting time is '
        'over', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(hours: 1)),
      );
      await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
      await outbox.flush();

      expect(await outbox.nextDue(), tenPast);
      expect(await outbox.nextDue(lane: 'x'), tenPast);
    });

    test('is not in the future for a write that is too old', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(hours: 1)),
      );
      await outbox.add('late', const {}, expiresAt: tenPast);
      await outbox.flush();

      now = tenPast.add(const Duration(minutes: 5));

      expect((await outbox.nextDue())!.isAfter(now), isFalse);
    });

    test('ignores the time of a write that is not first in its lane', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retryAfter(Duration(hours: 1)),
      );
      await outbox.add('edit', const {}, lane: 'x');
      await outbox.add('late', const {}, lane: 'x', expiresAt: tenPast);
      await outbox.flush();

      expect(await outbox.nextDue(), start.add(const Duration(hours: 1)));
    });
  });

  group('coalesce and expiresAt', () {
    late int asked;

    Map<String, Object?>? merge(OutboxEntry waiting, OutboxEntry added) {
      asked++;
      return {...waiting.payload, ...added.payload};
    }

    setUp(() => asked = 0);

    test('two writes with the same time are merged and keep it', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: merge,
      );
      final first = await outbox.add('late', const {
        'minutes': 5,
      }, expiresAt: tenPast);

      final second = await outbox.add('late', const {
        'minutes': 10,
      }, expiresAt: tenPast.toLocal());

      expect(asked, 1);
      expect(second.id, first.id);
      expect(second.expiresAt, tenPast);
      final waiting = (await outbox.pending()).single;
      expect(waiting.payload, {'minutes': 10});
      expect(waiting.expiresAt, tenPast);
    });

    test('a waiting write whose store returns the time as local time is '
        'still the same time', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: merge,
      );
      await store.put(
        OutboxEntry(
          id: 'w',
          type: 'late',
          payload: const {'minutes': 5},
          createdAt: start,
          expiresAt: DateTime.fromMicrosecondsSinceEpoch(
            tenPast.microsecondsSinceEpoch,
          ),
        ),
      );

      final second = await outbox.add('late', const {
        'minutes': 10,
      }, expiresAt: tenPast);

      expect(asked, 1);
      expect(second.id, 'w');
      expect(await outbox.pending(), hasLength(1));
    });

    test('two writes with different times stay two, and the hook is not '
        'asked', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: merge,
      );
      await outbox.add('late', const {'minutes': 5}, expiresAt: tenPast);

      await outbox.add('late', const {
        'minutes': 10,
      }, expiresAt: tenPast.add(const Duration(minutes: 1)));

      expect(asked, 0);
      expect(await outbox.pending(), hasLength(2));
    });

    test('a write with a time does not join one without', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: merge,
      );
      await outbox.add('edit', const {'a': 1});

      await outbox.add('edit', const {'b': 2}, expiresAt: tenPast);

      expect(asked, 0);
      final waiting = await outbox.pending();
      expect([for (final entry in waiting) entry.expiresAt], [null, tenPast]);
    });

    test('a write without a time does not join one with a time', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: merge,
      );
      await outbox.add('edit', const {'a': 1}, expiresAt: tenPast);

      await outbox.add('edit', const {'b': 2});
      now = tenPast;
      final report = await outbox.flush();

      expect(asked, 0);
      expect(report.dropped.single.entry.payload, {'a': 1});
      expect(report.sent.single.payload, {'b': 2});
    });

    test('two writes without a time are merged as before', () async {
      final outbox = outboxWith(
        (_) => const SendResult.done(),
        coalesce: merge,
      );
      await outbox.add('edit', const {'a': 1});

      await outbox.add('edit', const {'b': 2});

      expect(asked, 1);
      expect((await outbox.pending()).single.payload, {'a': 1, 'b': 2});
    });
  });

  group('FileOutboxStore and expiresAt', () {
    late Directory directory;
    late File file;

    setUp(() async {
      directory = await Directory.systemTemp.createTemp('write_outbox_test');
      file = File('${directory.path}/outbox.jsonl');
    });

    tearDown(() => directory.delete(recursive: true));

    test('the time survives a restart, and the write is dropped after '
        'it', () async {
      final before = Outbox(
        store: FileOutboxStore(file),
        send: (_) async => const SendResult.unreachable(),
        now: () => now,
      );
      await before.add('late', const {}, expiresAt: tenPast);
      await before.add('edit', const {});
      await before.flush();

      now = tenPast;
      final sent = <String>[];
      final after = Outbox(
        store: FileOutboxStore(file),
        send: (entry) async {
          sent.add(entry.type);
          return const SendResult.done();
        },
        now: () => now,
      );
      final report = await after.flush();

      expect(sent, ['edit']);
      expect(report.dropped.single.expired, isTrue);
      expect(report.dropped.single.entry.expiresAt, tenPast);
      expect(await FileOutboxStore(file).loadAll(), isEmpty);
    });

    test('a file written before there was an expiresAt is read', () async {
      final line = jsonEncode({
        'id': 'old',
        'type': 'edit',
        'payload': {'a': 1},
        'createdAt': '2026-12-01T08:00:00.000Z',
        'lane': 'default',
        'attempts': 2,
        'nextAttemptAt': null,
        'lastError': 'HTTP 500',
      });
      await file.writeAsString('$line\n');

      final loaded = (await FileOutboxStore(file).loadAll()).single;

      expect(loaded.id, 'old');
      expect(loaded.attempts, 2);
      expect(loaded.expiresAt, isNull);
    });
  }, testOn: 'vm');
}

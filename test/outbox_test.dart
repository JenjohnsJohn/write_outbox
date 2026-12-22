import 'dart:async';
import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  // A Tuesday morning; tests move the clock by assigning to `now`.
  final start = DateTime.utc(2026, 12, 8, 9);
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
  }) => Outbox(
    store: store,
    send: (entry) async {
      requests.add(entry.type);
      return send(entry);
    },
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

  group('add', () {
    test('saves the write before anything is sent', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      final entry = await outbox.add('booking.create', {'serviceId': 'wash'});

      expect(requests, isEmpty);
      expect(entry.createdAt, start);
      expect(entry.attempts, 0);
      expect((await outbox.pending()).single.id, entry.id);
    });

    test('gives every write its own id', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      final ids = {
        for (var i = 0; i < 50; i++) (await outbox.add('t', const {})).id,
      };

      expect(ids, hasLength(50));
    });

    test('replaces an earlier write with the same id', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      await outbox.add('profile.update', {'name': 'A'}, id: 'profile');
      await outbox.add('profile.update', {'name': 'B'}, id: 'profile');

      expect((await outbox.pending()).single.payload, {'name': 'B'});
    });

    test('is not affected by later changes to the map it was given', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      final payload = <String, Object?>{'name': 'A'};

      final entry = await outbox.add('profile.update', payload);

      expect(() => entry.payload['name'] = 'B', throwsUnsupportedError);
    });
  });

  group('flush', () {
    test('delivers writes in the order they were added', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('first', const {});
      await outbox.add('second', const {});
      await outbox.add('third', const {});

      final report = await outbox.flush();

      expect(requests, ['first', 'second', 'third']);
      expect(report.sent.map((e) => e.type), ['first', 'second', 'third']);
      expect(report.isDrained, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('reports an empty outbox as drained', () async {
      final report = await outboxWith((_) => const SendResult.done()).flush();

      expect(report.sent, isEmpty);
      expect(report.dropped, isEmpty);
      expect(report.isDrained, isTrue);
    });

    test('keeps a write that could not be sent and schedules it', () async {
      final outbox = outboxWith((_) => const SendResult.retry('offline'));
      await outbox.add('booking.create', const {});

      final report = await outbox.flush();

      final kept = (await outbox.pending()).single;
      expect(report.waiting, 1);
      expect(report.isDrained, isFalse);
      expect(kept.attempts, 1);
      expect(kept.lastError, 'offline');
      expect(kept.nextAttemptAt, start.add(const Duration(seconds: 2)));
    });

    test('does not send a write before it is due', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('booking.create', const {});
      await outbox.flush();

      now = start.add(const Duration(milliseconds: 1999));
      await outbox.flush();
      expect(requests, hasLength(1));

      now = start.add(const Duration(seconds: 2));
      await outbox.flush();
      expect(requests, hasLength(2));
    });

    test('waits longer after every failed attempt', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('booking.create', const {});

      await outbox.flush();
      now = now.add(const Duration(seconds: 2));
      await outbox.flush();

      final kept = (await outbox.pending()).single;
      expect(kept.attempts, 2);
      expect(kept.nextAttemptAt, now.add(const Duration(seconds: 4)));
    });

    test('a waiting write holds back later writes in its lane', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'booking.create'
            ? const SendResult.retry()
            : const SendResult.done(),
      );
      await outbox.add('booking.create', const {});
      await outbox.add('booking.reschedule', const {});

      final report = await outbox.flush();

      expect(requests, ['booking.create']);
      expect(report.waiting, 2);
    });

    test('a waiting write does not hold back other lanes', () async {
      final outbox = outboxWith(
        (entry) => entry.lane == 'booking:1'
            ? const SendResult.retry()
            : const SendResult.done(),
      );
      await outbox.add('booking.create', const {}, lane: 'booking:1');
      await outbox.add('booking.cancel', const {}, lane: 'booking:1');
      await outbox.add('profile.update', const {}, lane: 'profile');

      final report = await outbox.flush();

      expect(requests, ['booking.create', 'profile.update']);
      expect(report.sent.single.type, 'profile.update');
      expect(report.waiting, 2);
    });

    test(
      'sends the held-back writes once the first one gets through',
      () async {
        var online = false;
        final outbox = outboxWith(
          (_) => online ? const SendResult.done() : const SendResult.retry(),
        );
        await outbox.add('booking.create', const {});
        await outbox.add('booking.reschedule', const {});
        await outbox.flush();

        online = true;
        now = now.add(const Duration(seconds: 2));
        final report = await outbox.flush();

        expect(report.sent.map((e) => e.type), [
          'booking.create',
          'booking.reschedule',
        ]);
        expect(report.isDrained, isTrue);
      },
    );

    test('treats a sender that throws as a failed attempt', () async {
      final outbox = outboxWith((_) => throw StateError('socket closed'));
      await outbox.add('booking.create', const {});

      final report = await outbox.flush();

      final kept = (await outbox.pending()).single;
      expect(report.waiting, 1);
      expect(kept.attempts, 1);
      expect(kept.lastError, contains('socket closed'));
    });

    test('drops a write the backend refuses and moves on', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'booking.create'
            ? const SendResult.discard('slot already taken')
            : const SendResult.done(),
      );
      await outbox.add('booking.create', const {});
      await outbox.add('profile.update', const {});

      final report = await outbox.flush();

      expect(report.dropped.single.entry.type, 'booking.create');
      expect(report.dropped.single.reason, 'slot already taken');
      expect(report.sent.single.type, 'profile.update');
      expect(await outbox.pending(), isEmpty);
    });

    test('gives up after maxAttempts and says why', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retry('503'),
        maxAttempts: 3,
      );
      await outbox.add('booking.create', const {});

      await outbox.flush();
      now = now.add(const Duration(seconds: 2));
      await outbox.flush();
      now = now.add(const Duration(seconds: 4));
      final report = await outbox.flush();

      expect(requests, hasLength(3));
      expect(report.dropped.single.reason, 'Gave up after 3 attempts: 503');
      expect(report.isDrained, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('runs one flush at a time', () async {
      final response = Completer<SendResult>();
      final outbox = outboxWith((_) => response.future);
      await outbox.add('booking.create', const {});

      final first = outbox.flush();
      final second = outbox.flush();
      response.complete(const SendResult.done());
      final reports = await Future.wait([first, second]);

      expect(requests, hasLength(1));
      expect(reports.first, same(reports.last));
    });

    test('can flush again after a flush has finished', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('first', const {});
      await outbox.flush();
      await outbox.add('second', const {});

      final report = await outbox.flush();

      expect(report.sent.single.type, 'second');
    });

    test('leaves a write added during a flush for the next one', () async {
      late Outbox outbox;
      var added = false;
      outbox = outboxWith((_) async {
        if (!added) {
          added = true;
          await outbox.add('added-meanwhile', const {});
        }
        return const SendResult.done();
      });
      await outbox.add('first', const {});

      final report = await outbox.flush();

      expect(report.sent.single.type, 'first');
      expect((await outbox.pending()).single.type, 'added-meanwhile');
    });

    group('when a write is replaced while it is being sent', () {
      // Sends the first request, replaces the write while that request is
      // on its way, and answers the first request with [result].
      Future<(Outbox, FlushReport)> replaceDuringSend(SendResult result) async {
        late Outbox outbox;
        var replaced = false;
        outbox = outboxWith((_) async {
          if (!replaced) {
            replaced = true;
            await outbox.add('profile.update', {'name': 'B'}, id: 'profile');
            return result;
          }
          return const SendResult.done();
        });
        await outbox.add('profile.update', {'name': 'A'}, id: 'profile');

        return (outbox, await outbox.flush());
      }

      test('keeps the newer write when the older one was delivered', () async {
        final (outbox, report) = await replaceDuringSend(
          const SendResult.done(),
        );

        expect(report.sent, isEmpty);
        expect(report.waiting, 1);
        expect((await outbox.pending()).single.payload, {'name': 'B'});
      });

      test('keeps the newer write when the older one was refused', () async {
        final (outbox, report) = await replaceDuringSend(
          const SendResult.discard('Name is taken'),
        );

        expect(report.dropped, isEmpty);
        expect(report.waiting, 1);
        expect((await outbox.pending()).single.payload, {'name': 'B'});
      });

      test('keeps the newer write when the older one has to wait', () async {
        final (outbox, report) = await replaceDuringSend(
          const SendResult.retry('HTTP 503'),
        );

        final entry = (await outbox.pending()).single;
        expect(report.waiting, 1);
        expect(entry.payload, {'name': 'B'});
        expect(entry.attempts, 0);
        expect(entry.nextAttemptAt, isNull);
      });

      test('keeps the newer write when the older one ran out of '
          'attempts', () async {
        late Outbox outbox;
        outbox = outboxWith((_) async {
          await outbox.add('profile.update', {'name': 'B'}, id: 'profile');
          return const SendResult.retry();
        }, maxAttempts: 1);
        await outbox.add('profile.update', {'name': 'A'}, id: 'profile');

        final report = await outbox.flush();

        expect(report.dropped, isEmpty);
        expect((await outbox.pending()).single.payload, {'name': 'B'});
      });

      test('keeps the newer write when the store is still saving it as '
          'the answer arrives', () async {
        final slowStore = _SlowPutStore(store);
        late Outbox outbox;
        late Future<OutboxEntry> replacing;
        outbox = Outbox(
          store: slowStore,
          send: (_) async {
            // Not awaited: the request finishes before the store has saved.
            replacing = outbox.add('profile.update', {'name': 'B'}, id: 'p');
            return const SendResult.done();
          },
          now: () => now,
        );
        await outbox.add('profile.update', {'name': 'A'}, id: 'p');
        slowStore.gate = Completer<void>();

        final flushing = outbox.flush();
        await pumpEventQueue();
        slowStore.gate!.complete();
        final report = await flushing;
        await replacing;

        expect(report.sent, isEmpty);
        expect((await outbox.pending()).single.payload, {'name': 'B'});
      });

      test('sends the newer write with the next flush', () async {
        final (outbox, _) = await replaceDuringSend(const SendResult.done());

        final report = await outbox.flush();

        expect(report.sent.single.payload, {'name': 'B'});
        expect(report.isDrained, isTrue);
        expect(await outbox.pending(), isEmpty);
        expect(await outbox.nextDue(), isNull);
      });

      test('is due at once', () async {
        final (outbox, _) = await replaceDuringSend(
          const SendResult.retry('HTTP 503'),
        );

        expect(await outbox.nextDue(), start);
      });

      test('holds back the later writes in its lane', () async {
        late Outbox outbox;
        var replaced = false;
        outbox = outboxWith((_) async {
          if (!replaced) {
            replaced = true;
            await outbox.add('profile.update', {'name': 'B'}, id: 'profile');
          }
          return const SendResult.done();
        });
        await outbox.add('profile.update', {'name': 'A'}, id: 'profile');
        await outbox.add('profile.photo', const {});

        final first = await outbox.flush();
        final second = await outbox.flush();

        expect(first.sent, isEmpty);
        expect(first.waiting, 2);
        expect(second.sent.map((entry) => entry.type), [
          'profile.update',
          'profile.photo',
        ]);
        expect(second.sent.first.payload, {'name': 'B'});
      });

      test('does not hold back other lanes', () async {
        late Outbox outbox;
        var replaced = false;
        outbox = outboxWith((_) async {
          if (!replaced) {
            replaced = true;
            await outbox.add(
              'profile.update',
              {'name': 'B'},
              id: 'profile',
              lane: 'profile',
            );
          }
          return const SendResult.done();
        });
        await outbox.add(
          'profile.update',
          {'name': 'A'},
          id: 'profile',
          lane: 'profile',
        );
        await outbox.add('booking.create', const {}, lane: 'booking:42');

        final report = await outbox.flush();

        expect(report.sent.single.type, 'booking.create');
        expect(report.waiting, 1);
      });

      test('still removes a write that was replaced before it was '
          'sent', () async {
        final outbox = outboxWith((_) => const SendResult.done());
        await outbox.add('profile.update', {'name': 'A'}, id: 'profile');
        await outbox.add('profile.update', {'name': 'B'}, id: 'profile');

        final report = await outbox.flush();

        expect(report.sent.single.payload, {'name': 'B'});
        expect(await outbox.pending(), isEmpty);
      });

      test('still removes a write when another one was added '
          'meanwhile', () async {
        late Outbox outbox;
        var added = false;
        outbox = outboxWith((_) async {
          if (!added) {
            added = true;
            await outbox.add('profile.update', {'name': 'B'}, id: 'other');
          }
          return const SendResult.done();
        });
        await outbox.add('profile.update', {'name': 'A'}, id: 'profile');

        final report = await outbox.flush();

        expect(report.sent.single.id, 'profile');
        expect((await outbox.pending()).single.id, 'other');
      });
    });
  });

  group('remove', () {
    test('takes a waiting write out of the outbox', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('booking.create', const {}, id: 'a');
      await outbox.add('booking.create', const {}, id: 'b');

      expect(await outbox.remove('a'), isTrue);

      expect((await outbox.pending()).single.id, 'b');
      final report = await outbox.flush();
      expect(report.sent.single.id, 'b');
      expect(requests, hasLength(1));
    });

    test('says so when there is no such write', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('booking.create', const {}, id: 'a');

      expect(await outbox.remove('missing'), isFalse);
      expect(await outbox.pending(), hasLength(1));
    });

    test('says so when the write was already delivered', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('booking.create', const {}, id: 'a');
      await outbox.flush();

      expect(await outbox.remove('a'), isFalse);
    });

    test('lets the rest of the lane go out', () async {
      var online = false;
      final outbox = outboxWith(
        (_) => online
            ? const SendResult.done()
            : const SendResult.retry('offline'),
      );
      await outbox.add('booking.create', const {}, id: 'create', lane: 'b:1');
      await outbox.add('booking.note', const {}, id: 'note', lane: 'b:1');
      await outbox.flush(); // 'create' failed and now waits 2 s.
      online = true;

      await outbox.remove('create');
      final report = await outbox.flush();

      expect(report.sent.single.id, 'note');
      expect(report.isDrained, isTrue);
    });

    test('moves nextDue on to the write behind it', () async {
      final outbox = outboxWith((_) => const SendResult.retry('offline'));
      await outbox.add('t', const {}, id: 'first');
      await outbox.flush(); // 'first' waits until start + 2 s.
      await outbox.add('t', const {}, id: 'second');

      await outbox.remove('first');

      expect(await outbox.nextDue(), start);
    });

    group('while the write is being sent', () {
      // Sends 'cancelled', takes it back while the request is on its way,
      // and answers the request with [result]. 'next' is behind it in the
      // same lane.
      Future<(Outbox, FlushReport)> removeDuringSend(
        SendResult result, {
        int maxAttempts = 8,
      }) async {
        late Outbox outbox;
        outbox = outboxWith((entry) async {
          if (entry.id != 'cancelled') return const SendResult.done();
          expect(await outbox.remove('cancelled'), isTrue);
          return result;
        }, maxAttempts: maxAttempts);
        await outbox.add('booking.create', const {}, id: 'cancelled');
        await outbox.add('booking.note', const {}, id: 'next');

        return (outbox, await outbox.flush());
      }

      test('does not put it back when the attempt failed', () async {
        final (outbox, report) = await removeDuringSend(
          const SendResult.retry('HTTP 503'),
        );

        expect(await outbox.pending(), isEmpty);
        expect(report.dropped, isEmpty);
        expect(report.sent.single.id, 'next');
        expect(report.isDrained, isTrue);
      });

      test('does not report it as given up on the last attempt', () async {
        final (outbox, report) = await removeDuringSend(
          const SendResult.retry('HTTP 503'),
          maxAttempts: 1,
        );

        expect(await outbox.pending(), isEmpty);
        expect(report.dropped, isEmpty);
      });

      test('reports it as sent when the backend accepted it', () async {
        final (outbox, report) = await removeDuringSend(
          const SendResult.done(),
        );

        expect(report.sent.map((entry) => entry.id), ['cancelled', 'next']);
        expect(await outbox.pending(), isEmpty);
      });

      test('reports it as dropped when the backend refused it', () async {
        final (outbox, report) = await removeDuringSend(
          const SendResult.discard('Slot is taken'),
        );

        expect(report.dropped.single.entry.id, 'cancelled');
        expect(report.dropped.single.reason, 'Slot is taken');
        expect(report.sent.single.id, 'next');
        expect(await outbox.pending(), isEmpty);
      });

      test('does not put it back when the sender throws', () async {
        late Outbox outbox;
        outbox = outboxWith((_) async {
          await outbox.remove('cancelled');
          throw StateError('no route to host');
        });
        await outbox.add('booking.create', const {}, id: 'cancelled');

        final report = await outbox.flush();

        expect(await outbox.pending(), isEmpty);
        expect(report.isDrained, isTrue);
      });

      test('keeps a write that is added again under the same id', () async {
        late Outbox outbox;
        var first = true;
        outbox = outboxWith((_) async {
          if (!first) return const SendResult.done();
          first = false;
          await outbox.remove('profile');
          await outbox.add('profile.update', {'name': 'B'}, id: 'profile');
          return const SendResult.retry('HTTP 503');
        });
        await outbox.add('profile.update', {'name': 'A'}, id: 'profile');

        final report = await outbox.flush();

        final entry = (await outbox.pending()).single;
        expect(report.waiting, 1);
        expect(entry.payload, {'name': 'B'});
        expect(entry.attempts, 0);
      });

      test('stays removed when it was replaced first', () async {
        late Outbox outbox;
        outbox = outboxWith((_) async {
          await outbox.add('profile.update', {'name': 'B'}, id: 'profile');
          await outbox.remove('profile');
          return const SendResult.retry('HTTP 503');
        });
        await outbox.add('profile.update', {'name': 'A'}, id: 'profile');

        final report = await outbox.flush();

        expect(await outbox.pending(), isEmpty);
        expect(report.isDrained, isTrue);
      });

      test('does not carry over to the next write of the flush', () async {
        late Outbox outbox;
        outbox = outboxWith((entry) async {
          if (entry.id == 'cancelled') await outbox.remove('cancelled');
          return const SendResult.retry('HTTP 503');
        });
        await outbox.add('t', const {}, id: 'cancelled', lane: 'a');
        await outbox.add('t', const {}, id: 'kept', lane: 'b');

        final report = await outbox.flush();

        final entry = (await outbox.pending()).single;
        expect(entry.id, 'kept');
        expect(entry.attempts, 1);
        expect(report.waiting, 1);
      });
    });
  });

  group('flush with retryNow', () {
    test('tries a write whose waiting time is not over', () async {
      var online = false;
      final outbox = outboxWith(
        (_) => online ? const SendResult.done() : const SendResult.retry(),
      );
      await outbox.add('booking.create', const {});
      await outbox.flush();

      // Half a second later the connection is back; the write is due in 2 s.
      online = true;
      now = start.add(const Duration(milliseconds: 500));
      expect((await outbox.flush()).waiting, 1);
      final report = await outbox.flush(retryNow: true);

      expect(requests, ['booking.create', 'booking.create']);
      expect(report.sent.single.type, 'booking.create');
      expect(report.isDrained, isTrue);
    });

    test('counts a failed attempt and waits the next, longer time', () async {
      final outbox = outboxWith((_) => const SendResult.retry('offline'));
      await outbox.add('booking.create', const {});
      await outbox.flush();

      now = start.add(const Duration(milliseconds: 500));
      final report = await outbox.flush(retryNow: true);

      final kept = (await outbox.pending()).single;
      expect(report.waiting, 1);
      expect(kept.attempts, 2);
      expect(kept.nextAttemptAt, now.add(const Duration(seconds: 4)));
    });

    test('drops a write after maxAttempts like any other flush', () async {
      final outbox = outboxWith(
        (_) => const SendResult.retry('offline'),
        maxAttempts: 3,
      );
      await outbox.add('booking.create', const {});

      await outbox.flush();
      await outbox.flush(retryNow: true);
      final report = await outbox.flush(retryNow: true);

      expect(requests, hasLength(3));
      expect(report.dropped.single.reason, 'Gave up after 3 attempts: offline');
      expect(await outbox.pending(), isEmpty);
    });

    test(
      'keeps the order of a lane when its first write fails again',
      () async {
        final outbox = outboxWith((_) => const SendResult.retry());
        await outbox.add('booking.create', const {}, lane: 'booking:1');
        await outbox.add('booking.cancel', const {}, lane: 'booking:1');
        await outbox.flush();

        await outbox.flush(retryNow: true);

        expect(requests, ['booking.create', 'booking.create']);
        expect((await outbox.pending()).map((e) => e.type), [
          'booking.create',
          'booking.cancel',
        ]);
      },
    );

    test('tries the waiting write of every lane', () async {
      var online = false;
      final outbox = outboxWith(
        (_) => online ? const SendResult.done() : const SendResult.retry(),
      );
      await outbox.add('a1', const {}, lane: 'a');
      await outbox.add('a2', const {}, lane: 'a');
      await outbox.add('b1', const {}, lane: 'b');
      await outbox.flush();
      requests.clear();

      online = true;
      final report = await outbox.flush(retryNow: true);

      expect(requests, ['a1', 'a2', 'b1']);
      expect(report.isDrained, isTrue);
    });

    test('leaves a flush that is already running as it was started', () async {
      final answer = Completer<SendResult>();
      var calls = 0;
      final outbox = outboxWith(
        (entry) => entry.type == 'slow' && calls++ == 0
            ? answer.future
            : const SendResult.retry(),
      );
      await outbox.add('waits', const {}, lane: 'a');
      await outbox.flush();
      await outbox.add('slow', const {}, lane: 'b');
      requests.clear();

      // 'waits' is due in 2 s and is skipped; 'slow' is on its way.
      final running = outbox.flush();
      await pumpEventQueue();
      final asked = outbox.flush(retryNow: true);
      answer.complete(const SendResult.done());

      expect(asked, same(running));
      expect((await asked).waiting, 1);
      expect(requests, ['slow']);

      await outbox.flush(retryNow: true);
      expect(requests, ['slow', 'waits']);
    });
  });

  group('nextDue', () {
    test('is null for an empty outbox', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      expect(await outbox.nextDue(), isNull);
    });

    test('is now for a write that has not been tried', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('booking.create', const {});

      expect(await outbox.nextDue(), start);
    });

    test('is the retry time of a write that failed', () async {
      final outbox = outboxWith((_) => const SendResult.retry());
      await outbox.add('booking.create', const {});
      await outbox.add('booking.reschedule', const {});
      await outbox.flush();

      // The second write is held back by the first, so it does not count.
      expect(await outbox.nextDue(), start.add(const Duration(seconds: 2)));
    });

    test('is the earliest time across lanes', () async {
      var failing = true;
      final outbox = outboxWith(
        (_) => failing ? const SendResult.retry() : const SendResult.done(),
      );
      await outbox.add('a', const {}, lane: 'a');
      await outbox.flush();
      await outbox.flush();
      failing = false;
      now = start.add(const Duration(seconds: 1));
      await outbox.add('b', const {}, lane: 'b');

      expect(await outbox.nextDue(), now);
    });
  });

  group('a write that changes while the flush is busy with another', () {
    // The flush is sending `first`; meanwhile the app changes `profile`,
    // which is next in line.
    Future<(Outbox, FlushReport, List<Object?>)> changeNextInLine(
      Future<void> Function(Outbox outbox) change, {
      SendResult profileResult = const SendResult.done(),
    }) async {
      late Outbox outbox;
      final names = <Object?>[];
      outbox = outboxWith((entry) async {
        if (entry.id == 'first') {
          await change(outbox);
          return const SendResult.done();
        }
        names.add(entry.payload['name']);
        return profileResult;
      });
      await outbox.add('booking.create', const {}, id: 'first', lane: 'a');
      await outbox.add('profile.update', {'name': 'A'}, id: 'profile');

      return (outbox, await outbox.flush(), names);
    }

    test('is sent in its new version when it was replaced', () async {
      final (outbox, report, names) = await changeNextInLine(
        (outbox) => outbox.add('profile.update', {'name': 'B'}, id: 'profile'),
      );

      expect(names, ['B']);
      expect(report.sent.last.payload, {'name': 'B'});
      expect(await outbox.pending(), isEmpty);
    });

    test('keeps its new version when the attempt fails', () async {
      final (outbox, report, _) = await changeNextInLine(
        (outbox) => outbox.add('profile.update', {'name': 'B'}, id: 'profile'),
        profileResult: const SendResult.retry('HTTP 503'),
      );

      final waiting = (await outbox.pending()).single;
      expect(waiting.payload, {'name': 'B'});
      expect(waiting.attempts, 1);
      expect(report.waiting, 1);
    });

    test('is not sent when it was taken back', () async {
      final (outbox, report, names) = await changeNextInLine(
        (outbox) => outbox.remove('profile'),
      );

      expect(names, isEmpty);
      expect(report.sent.single.id, 'first');
      expect(report.isDrained, isTrue);
      expect(await outbox.pending(), isEmpty);
    });

    test('no longer holds back its lane when it was taken back', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.id == 'first') await outbox.remove('create');
        return const SendResult.done();
      });
      await outbox.add('other', const {}, id: 'first', lane: 'a');
      await outbox.add('booking.create', const {}, id: 'create', lane: 'b');
      await outbox.add('booking.note', const {}, id: 'note', lane: 'b');

      final report = await outbox.flush();

      expect(report.sent.map((entry) => entry.id), ['first', 'note']);
    });
  });

  group('the waiting count of a flush', () {
    test('includes a write that was added while the flush ran', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.type == 'booking.create') {
          await outbox.add('booking.note', const {});
        }
        return const SendResult.done();
      });
      await outbox.add('booking.create', const {});

      final report = await outbox.flush();

      expect(report.sent.single.type, 'booking.create');
      expect(report.waiting, 1);
      expect(report.isDrained, isFalse);
      expect((await outbox.pending()).single.type, 'booking.note');
    });

    test('leaves out a waiting write that was taken back meanwhile', () async {
      late Outbox outbox;
      outbox = outboxWith((entry) async {
        if (entry.id == 'first') await outbox.remove('later');
        return const SendResult.done();
      });
      // Its lane is waiting for a retry, so the flush passes it by.
      await store.put(
        OutboxEntry(
          id: 'later',
          type: 'profile.update',
          payload: const {},
          createdAt: start,
          lane: 'profile',
          attempts: 1,
          nextAttemptAt: start.add(const Duration(minutes: 1)),
        ),
      );
      await outbox.add('booking.create', const {}, id: 'first');

      final report = await outbox.flush();

      expect(report.sent.single.id, 'first');
      expect(report.waiting, 0);
      expect(report.isDrained, isTrue);
    });

    test('matches the outbox when nothing changed during the flush', () async {
      final outbox = outboxWith(
        (entry) => entry.type == 'ok'
            ? const SendResult.done()
            : const SendResult.retry('HTTP 503'),
      );
      await outbox.add('ok', const {}, lane: 'a');
      await outbox.add('later', const {}, lane: 'b');
      await outbox.add('behind', const {}, lane: 'b');

      final report = await outbox.flush();

      expect(report.waiting, 2);
      expect(await outbox.pending(), hasLength(report.waiting));
    });
  });

  group('changes', () {
    // The events [action] causes. Events arrive after the call that caused
    // them has returned, so earlier ones are let through first.
    late int events;
    Future<int> eventsAfter(Future<void> Function() action) async {
      await pumpEventQueue();
      final before = events;
      await action();
      await pumpEventQueue();
      return events - before;
    }

    Outbox listenedOutbox(
      FutureOr<SendResult> Function(OutboxEntry entry) send, {
      int maxAttempts = 8,
    }) {
      events = 0;
      final outbox = outboxWith(send, maxAttempts: maxAttempts);
      outbox.changes.listen((_) => events++);
      return outbox;
    }

    test('fires after add', () async {
      final outbox = listenedOutbox((_) => const SendResult.done());

      expect(await eventsAfter(() => outbox.add('t', const {})), 1);
    });

    test('fires when a write is replaced', () async {
      final outbox = listenedOutbox((_) => const SendResult.done());
      await outbox.add('profile', {'name': 'A'}, id: 'profile');

      expect(
        await eventsAfter(
          () => outbox.add('profile', {'name': 'B'}, id: 'profile'),
        ),
        1,
      );
    });

    test('fires when a waiting write is taken back', () async {
      final outbox = listenedOutbox((_) => const SendResult.done());
      final entry = await outbox.add('t', const {});

      expect(await eventsAfter(() => outbox.remove(entry.id)), 1);
    });

    test('does not fire when remove finds nothing', () async {
      final outbox = listenedOutbox((_) => const SendResult.done());
      await outbox.add('t', const {});

      expect(await eventsAfter(() => outbox.remove('unknown')), 0);
    });

    test('fires once for each write a flush delivers', () async {
      final outbox = listenedOutbox((_) => const SendResult.done());
      await outbox.add('a', const {});
      await outbox.add('b', const {});
      await outbox.add('c', const {});

      expect(await eventsAfter(outbox.flush), 3);
    });

    test('fires for a write the backend refuses', () async {
      final outbox = listenedOutbox((_) => const SendResult.discard('no'));
      await outbox.add('t', const {});

      expect(await eventsAfter(outbox.flush), 1);
    });

    test('fires for a failed attempt, because the entry changed', () async {
      final outbox = listenedOutbox((_) => const SendResult.retry('offline'));
      await outbox.add('t', const {});

      expect(await eventsAfter(outbox.flush), 1);
      expect((await outbox.pending()).single.lastError, 'offline');
    });

    test('fires when a write is given up', () async {
      final outbox = listenedOutbox(
        (_) => const SendResult.retry(),
        maxAttempts: 1,
      );
      await outbox.add('t', const {});

      expect(await eventsAfter(outbox.flush), 1);
      expect(await outbox.pending(), isEmpty);
    });

    test('does not fire for a flush of an empty outbox', () async {
      final outbox = listenedOutbox((_) => const SendResult.done());

      expect(await eventsAfter(outbox.flush), 0);
    });

    test('does not fire for a flush in which nothing is due', () async {
      final outbox = listenedOutbox((_) => const SendResult.retry());
      await outbox.add('t', const {});
      await outbox.flush();

      // Still inside the 2 s wait: no request, no change.
      now = start.add(const Duration(seconds: 1));
      expect(await eventsAfter(outbox.flush), 0);
      expect(requests, hasLength(1));
    });

    test('the store already has the change when the event arrives', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      final counts = <int>[];
      outbox.changes.listen((_) async {
        counts.add((await outbox.pending()).length);
      });

      await outbox.add('a', const {});
      await pumpEventQueue();
      await outbox.add('b', const {});
      await pumpEventQueue();
      final entry = await outbox.add('c', const {});
      await pumpEventQueue();
      await outbox.remove(entry.id);
      await pumpEventQueue();

      expect(counts, [1, 2, 3, 2]);
    });

    test('a listener may flush from inside the event', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      outbox.changes.listen((_) => outbox.flush());

      await outbox.add('t', const {});
      await pumpEventQueue();

      expect(requests, ['t']);
      expect(await outbox.pending(), isEmpty);
    });

    test('reaches every listener', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      var first = 0;
      var second = 0;
      outbox.changes.listen((_) => first++);
      outbox.changes.listen((_) => second++);

      await outbox.add('t', const {});
      await pumpEventQueue();

      expect([first, second], [1, 1]);
    });

    test('does not replay earlier changes to a late listener', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      await outbox.add('t', const {});
      await pumpEventQueue();

      var late = 0;
      outbox.changes.listen((_) => late++);
      await pumpEventQueue();

      expect(late, 0);
    });

    test('does not report a failed attempt of a write that was taken back '
        'during its request', () async {
      final answer = Completer<SendResult>();
      final outbox = listenedOutbox((_) => answer.future);
      final entry = await outbox.add('t', const {});
      final flush = outbox.flush();
      await pumpEventQueue();

      // One event for the removal; the failed attempt changes nothing.
      expect(await eventsAfter(() => outbox.remove(entry.id)), 1);
      expect(
        await eventsAfter(() async {
          answer.complete(const SendResult.retry());
          await flush;
        }),
        0,
      );
    });

    test('close ends the stream', () async {
      final outbox = outboxWith((_) => const SendResult.done());
      var done = false;
      outbox.changes.listen((_) {}, onDone: () => done = true);

      await outbox.close();

      expect(done, isTrue);
    });

    test('the outbox keeps working after close, without events', () async {
      final outbox = listenedOutbox((_) => const SendResult.done());
      await outbox.close();

      expect(
        await eventsAfter(() async {
          await outbox.add('t', const {});
          await outbox.flush();
        }),
        0,
      );
      expect(requests, ['t']);
      expect(await outbox.pending(), isEmpty);
    });

    test('close can be called twice', () async {
      final outbox = outboxWith((_) => const SendResult.done());

      await outbox.close();
      await outbox.close();
    });
  });

  test('refuses a maxAttempts below 1', () {
    expect(
      () => outboxWith((_) => const SendResult.done(), maxAttempts: 0),
      throwsRangeError,
    );
  });
}

/// A store whose `put` waits for [gate] before it saves, like a store that
/// is busy writing to disk.
final class _SlowPutStore implements OutboxStore {
  _SlowPutStore(this._inner);

  final OutboxStore _inner;

  /// While set, every `put` waits until this completes.
  Completer<void>? gate;

  @override
  Future<List<OutboxEntry>> loadAll() => _inner.loadAll();

  @override
  Future<void> put(OutboxEntry entry) async {
    await gate?.future;
    await _inner.put(entry);
  }

  @override
  Future<void> remove(String id) => _inner.remove(id);
}

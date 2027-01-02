import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

// The id `add` gives a write when the app passes none: the time, a count
// and a random number, each in base 36, joined with `-`.
//
// This file exists because of the random part. It was asked for with
// `nextInt(1 << 32)`. On the Dart VM that is 4294967296; compiled to
// JavaScript a shift is done on 32 bits and the result is 0, which
// `nextInt` refuses with a RangeError - so on the web every `add` without
// an id threw. The tests below pass on the VM with either spelling. They
// only tell the two apart when they run compiled to JavaScript
// (`dart test -p node`), which CI does.

/// A [Random] that answers [value] and writes down what it was asked for.
final class _Fixed implements Random {
  _Fixed(this.value);

  final int value;
  final List<int> asked = [];

  @override
  int nextInt(int max) {
    asked.add(max);
    return value;
  }

  @override
  double nextDouble() => 0;

  @override
  bool nextBool() => false;
}

void main() {
  final start = DateTime.utc(2026, 12, 8, 9);

  Outbox outboxWith({Random? random, DateTime Function()? now}) => Outbox(
    store: InMemoryOutboxStore(),
    send: (_) async => const SendResult.done(),
    now: now ?? () => start,
    random: random,
  );

  group('the id of a write added without one', () {
    test('is given with the random source an outbox has by default', () async {
      final outbox = outboxWith();

      final entry = await outbox.add('booking.create', const {});

      expect(entry.id, isNotEmpty);
      expect((await outbox.pending()).single.id, entry.id);
    });

    test('has three parts in base 36: time, count, random', () async {
      final outbox = outboxWith(random: _Fixed(35));

      final id = (await outbox.add('booking.create', const {})).id;

      expect(id, matches(RegExp(r'^[0-9a-z]+-[0-9a-z]+-[0-9a-z]+$')));
      final parts = id.split('-');
      expect(int.parse(parts[0], radix: 36), start.microsecondsSinceEpoch);
      expect(parts[1], '0');
      expect(parts[2], 'z');
    });

    test('asks for a number below 2 to the power of 32, once', () async {
      final random = _Fixed(7);
      final outbox = outboxWith(random: random);

      await outbox.add('booking.create', const {});

      // Not written as a shift here either: see the comment at the top.
      expect(random.asked, [4294967296]);
    });

    test('takes the largest number the random source can give', () async {
      final outbox = outboxWith(random: _Fixed(4294967295));

      final id = (await outbox.add('booking.create', const {})).id;

      expect(id.split('-').last, '1z141z3');
      expect(int.parse(id.split('-').last, radix: 36), 4294967295);
    });

    test('takes zero', () async {
      final outbox = outboxWith(random: _Fixed(0));

      final id = (await outbox.add('booking.create', const {})).id;

      expect(id.split('-').last, '0');
    });

    test('counts up within one outbox, at the same instant', () async {
      final outbox = outboxWith(random: _Fixed(7));

      final ids = [
        for (var i = 0; i < 40; i++)
          (await outbox.add('booking.create', const {})).id,
      ];

      expect(ids.toSet(), hasLength(40));
      expect(
        [for (final id in ids) id.split('-')[1]],
        [for (var i = 0; i < 40; i++) i.toRadixString(36)],
      );
    });

    test('carries the time of the clock the outbox was given', () async {
      var now = start;
      final outbox = outboxWith(random: _Fixed(7), now: () => now);

      final first = (await outbox.add('booking.create', const {})).id;
      now = start.add(const Duration(microseconds: 1));
      final second = (await outbox.add('booking.create', const {})).id;

      int time(String id) => int.parse(id.split('-').first, radix: 36);
      expect(time(second) - time(first), 1);
    });

    test('differs between two outboxes that start at the same instant, '
        'by the random part alone', () async {
      final one = outboxWith(random: _Fixed(1));
      final other = outboxWith(random: _Fixed(2));

      final a = (await one.add('booking.create', const {})).id;
      final b = (await other.add('booking.create', const {})).id;

      expect(a, isNot(b));
      expect(a.split('-').take(2), b.split('-').take(2));
    });

    test('is not used when the app passes an id', () async {
      final random = _Fixed(7);
      final outbox = outboxWith(random: random);

      final entry = await outbox.add('profile.update', const {}, id: 'me');

      expect(entry.id, 'me');
      expect(random.asked, isEmpty);
    });

    test('is 200 different ids for 200 writes with a seeded source', () async {
      final outbox = outboxWith(random: Random(1));

      final ids = {
        for (var i = 0; i < 200; i++)
          (await outbox.add('booking.create', const {})).id,
      };

      expect(ids, hasLength(200));
    });
  });
}

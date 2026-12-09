import 'dart:math';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  group('Backoff without jitter', () {
    const backoff = Backoff(
      initial: Duration(seconds: 2),
      max: Duration(minutes: 1),
      jitter: 0,
    );

    test('doubles the wait with every failed attempt', () {
      expect(backoff.delayFor(1), const Duration(seconds: 2));
      expect(backoff.delayFor(2), const Duration(seconds: 4));
      expect(backoff.delayFor(3), const Duration(seconds: 8));
    });

    test('never waits longer than max', () {
      expect(backoff.delayFor(6), const Duration(minutes: 1));
      expect(backoff.delayFor(7), const Duration(minutes: 1));
    });

    test('stays at max for attempt numbers that would overflow', () {
      expect(backoff.delayFor(5000), const Duration(minutes: 1));
    });

    test('rejects an attempt number below 1', () {
      expect(() => backoff.delayFor(0), throwsRangeError);
    });
  });

  group('Backoff with jitter', () {
    const backoff = Backoff(
      initial: Duration(seconds: 10),
      max: Duration(seconds: 15),
      jitter: 0.2,
    );

    test('moves the wait by at most the jitter share', () {
      final random = Random(7);
      for (var i = 0; i < 200; i++) {
        final delay = backoff.delayFor(1, random: random);
        expect(delay, greaterThanOrEqualTo(const Duration(seconds: 8)));
        expect(delay, lessThanOrEqualTo(const Duration(seconds: 12)));
      }
    });

    test('does not give every caller the same wait', () {
      final random = Random(7);
      final delays = {
        for (var i = 0; i < 20; i++) backoff.delayFor(1, random: random),
      };
      expect(delays.length, greaterThan(1));
    });

    test('keeps a jittered wait within max', () {
      final random = Random(7);
      for (var i = 0; i < 200; i++) {
        expect(
          backoff.delayFor(4, random: random),
          lessThanOrEqualTo(const Duration(seconds: 15)),
        );
      }
    });
  });
}

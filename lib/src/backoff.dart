import 'dart:math' as math;

/// How long to wait before the next attempt: exponential, capped, with jitter.
final class Backoff {
  /// Creates a policy. With the defaults the waits are about 2 s, 4 s, 8 s
  /// and so on, up to 5 minutes, each moved by up to 20 % in either direction.
  const Backoff({
    this.initial = const Duration(seconds: 2),
    this.factor = 2,
    this.max = const Duration(minutes: 5),
    this.jitter = 0.2,
  }) : assert(factor >= 1, 'factor must be at least 1'),
       assert(jitter >= 0 && jitter <= 1, 'jitter must be between 0 and 1');

  /// The wait after the first failed attempt.
  final Duration initial;

  /// The wait grows by this factor with every further failed attempt.
  final double factor;

  /// No wait is longer than this.
  final Duration max;

  /// The share of the wait that is random, from 0 (none) to 1. Jitter keeps
  /// many devices that lost the connection together from all retrying at
  /// the same instant when it comes back.
  final double jitter;

  static final math.Random _sharedRandom = math.Random();

  /// The wait after failed attempt number [attempt] (1 for the first).
  Duration delayFor(int attempt, {math.Random? random}) {
    if (attempt < 1) {
      throw RangeError.range(attempt, 1, null, 'attempt');
    }
    final limit = max.inMicroseconds.toDouble();
    // pow on doubles turns into infinity instead of overflowing, and min
    // brings it back to the limit.
    final grown = initial.inMicroseconds * math.pow(factor, attempt - 1);
    final capped = math.min(grown.toDouble(), limit);
    final offset = jitter == 0
        ? 0.0
        : capped * jitter * ((random ?? _sharedRandom).nextDouble() * 2 - 1);
    return Duration(microseconds: (capped + offset).clamp(0.0, limit).round());
  }
}

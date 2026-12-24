/// One write that waits in the outbox until the backend has accepted it.
///
/// The [id] stays the same across all attempts. Send it to the backend as an
/// idempotency key: delivery is at-least-once, so a write whose response was
/// lost on the way back is sent again.
final class OutboxEntry {
  /// Creates an entry. Apps normally call `Outbox.add` instead.
  const OutboxEntry({
    required this.id,
    required this.type,
    required this.payload,
    required this.createdAt,
    this.lane = defaultLane,
    this.attempts = 0,
    this.nextAttemptAt,
    this.lastError,
    this.expiresAt,
  });

  /// Reads an entry written by [toJson].
  ///
  /// Throws a [FormatException] when a field is missing or has the wrong type,
  /// so a store finds out about a damaged row when it loads it.
  factory OutboxEntry.fromJson(Map<String, Object?> json) {
    if (json case {
      'id': final String id,
      'type': final String type,
      'payload': final Map<String, Object?> payload,
      'createdAt': final String createdAt,
      'lane': final String lane,
      'attempts': final int attempts,
    }) {
      return OutboxEntry(
        id: id,
        type: type,
        payload: payload,
        createdAt: DateTime.parse(createdAt),
        lane: lane,
        attempts: attempts,
        nextAttemptAt: switch (json['nextAttemptAt']) {
          null => null,
          final String value => DateTime.parse(value),
          final other => throw FormatException(
            'nextAttemptAt is not a string',
            other,
          ),
        },
        lastError: switch (json['lastError']) {
          null => null,
          final String value => value,
          final other => throw FormatException(
            'lastError is not a string',
            other,
          ),
        },
        // Files written before 0.8.0 have no such key.
        expiresAt: switch (json['expiresAt']) {
          null => null,
          final String value => DateTime.parse(value),
          final other => throw FormatException(
            'expiresAt is not a string',
            other,
          ),
        },
      );
    }
    throw FormatException('Not an outbox entry', json);
  }

  /// The lane of entries that were added without one.
  static const String defaultLane = 'default';

  /// Identifies this write. Unique within the outbox.
  final String id;

  /// What kind of write this is, for example `booking.create`. The sender
  /// uses it to pick the request to make.
  final String type;

  /// The data of the write. Keep it JSON-encodable so any store can save it.
  final Map<String, Object?> payload;

  /// When the write was added (UTC).
  final DateTime createdAt;

  /// Entries in one lane are delivered in the order they were added.
  final String lane;

  /// How many attempts have failed so far.
  final int attempts;

  /// The earliest time for the next attempt (UTC), or `null` when the entry
  /// can be sent right away.
  final DateTime? nextAttemptAt;

  /// Why the last attempt failed, if one did.
  final String? lastError;

  /// The time (UTC) from which this write is no longer worth sending, or
  /// `null` when it never gets too old. See `Outbox.add`.
  final DateTime? expiresAt;

  /// Whether this write is too old to be sent at [time]: it has an
  /// [expiresAt] and [time] is not before it.
  bool isExpiredAt(DateTime time) {
    final end = expiresAt;
    return end != null && !time.isBefore(end);
  }

  /// A copy of this entry after a failed attempt.
  OutboxEntry afterFailedAttempt({
    required DateTime nextAttemptAt,
    required String? error,
  }) => OutboxEntry(
    id: id,
    type: type,
    payload: payload,
    createdAt: createdAt,
    lane: lane,
    attempts: attempts + 1,
    nextAttemptAt: nextAttemptAt,
    lastError: error,
    expiresAt: expiresAt,
  );

  /// A JSON-encodable form of this entry, as long as [payload] is.
  Map<String, Object?> toJson() => {
    'id': id,
    'type': type,
    'payload': payload,
    'createdAt': createdAt.toUtc().toIso8601String(),
    'lane': lane,
    'attempts': attempts,
    'nextAttemptAt': nextAttemptAt?.toUtc().toIso8601String(),
    'lastError': lastError,
    'expiresAt': expiresAt?.toUtc().toIso8601String(),
  };

  @override
  String toString() =>
      'OutboxEntry($id, $type, lane: $lane, attempts: $attempts)';
}

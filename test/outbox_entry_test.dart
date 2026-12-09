import 'dart:convert';

import 'package:test/test.dart';
import 'package:write_outbox/write_outbox.dart';

void main() {
  final entry = OutboxEntry(
    id: 'a1',
    type: 'booking.create',
    payload: const {
      'serviceId': 'wash',
      'extras': ['wax'],
    },
    createdAt: DateTime.utc(2026, 12, 8, 9),
    lane: 'booking:42',
    attempts: 2,
    nextAttemptAt: DateTime.utc(2026, 12, 8, 9, 0, 8),
    lastError: 'timeout',
  );

  test('survives a trip through encoded JSON', () {
    final decoded =
        jsonDecode(jsonEncode(entry.toJson())) as Map<String, Object?>;
    final restored = OutboxEntry.fromJson(decoded);

    expect(restored.id, 'a1');
    expect(restored.type, 'booking.create');
    expect(restored.payload, entry.payload);
    expect(restored.createdAt, entry.createdAt);
    expect(restored.lane, 'booking:42');
    expect(restored.attempts, 2);
    expect(restored.nextAttemptAt, entry.nextAttemptAt);
    expect(restored.lastError, 'timeout');
  });

  test('stores times as UTC even when given local ones', () {
    final local = DateTime(2026, 12, 8, 10);
    final json = OutboxEntry(
      id: 'a2',
      type: 't',
      payload: const {},
      createdAt: local,
    ).toJson();

    expect(json['createdAt'], local.toUtc().toIso8601String());
    expect(json['createdAt'], endsWith('Z'));
  });

  test('reads an entry that never failed', () {
    final restored = OutboxEntry.fromJson(const {
      'id': 'a3',
      'type': 't',
      'payload': <String, Object?>{},
      'createdAt': '2026-12-08T09:00:00.000Z',
      'lane': 'default',
      'attempts': 0,
    });

    expect(restored.nextAttemptAt, isNull);
    expect(restored.lastError, isNull);
  });

  test('refuses a row with a missing or mistyped field', () {
    final missingType = entry.toJson()..remove('type');
    final attemptsAsText = entry.toJson()..['attempts'] = '2';
    final nextAttemptAsNumber = entry.toJson()..['nextAttemptAt'] = 17;

    expect(() => OutboxEntry.fromJson(missingType), throwsFormatException);
    expect(() => OutboxEntry.fromJson(attemptsAsText), throwsFormatException);
    expect(
      () => OutboxEntry.fromJson(nextAttemptAsNumber),
      throwsFormatException,
    );
  });

  test('a failed attempt counts up and keeps everything else', () {
    final next = DateTime.utc(2026, 12, 8, 9, 1);
    final failed = entry.afterFailedAttempt(nextAttemptAt: next, error: '503');

    expect(failed.attempts, 3);
    expect(failed.nextAttemptAt, next);
    expect(failed.lastError, '503');
    expect(failed.id, entry.id);
    expect(failed.lane, entry.lane);
    expect(failed.payload, entry.payload);
    expect(failed.createdAt, entry.createdAt);
  });
}

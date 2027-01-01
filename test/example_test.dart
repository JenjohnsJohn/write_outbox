@TestOn('vm')
library;

import 'dart:io';

import 'package:test/test.dart';

// What example/write_outbox_example.dart prints, line for line. CI runs
// the example, and until now nothing read what it printed.
//
// The example is started as a process with the Dart executable that runs
// the tests, from the package root (where `dart test` starts).
//
// The expected lines are typed in here and were read against the
// example's code. They are not derived from it: a change of the example
// has to be made here too.

const _example = 'example/write_outbox_example.dart';

// While the app is offline.
const _offline = [
  'Offline: FlushReport(sent: 0, dropped: 0, failed: 0, waiting: 5, '
      'unreachable)',
  '  backend not reached: no connection',
  '  not sent in time: booking.late',
  '  unsent per booking: {booking:42: 2, booking:43: 2}',
];

// The requests of the second flush, in the order they are made.
const _received = [
  '  backend received booking.create '
      '{id: 42, start: 2026-12-10T09:00:00Z}',
  '  backend received booking.reschedule '
      '{id: 42, start: 2026-12-10T14:00:00Z}',
];

// What the listener of `changes` prints during the second flush.
const _notSaved = [
  '  not saved yet: 3',
  '  not saved yet: 2',
  '  not saved yet: 1',
  '  not saved yet: 0',
];

// The report of the second flush.
const _online = [
  'Online:  FlushReport(sent: 2, dropped: 2, failed: 0, waiting: 0)',
  '  dropped booking.create: a booking needs a start time',
  '  dropped booking.note: a booking needs a start time '
      '(not sent, went with it)',
];

void main() {
  late ProcessResult result;
  late List<String> lines;

  setUpAll(() async {
    result = await Process.run(Platform.resolvedExecutable, ['run', _example]);
    lines = (result.stdout as String)
        .split('\n')
        .map((line) => line.trimRight())
        .toList();
    while (lines.isNotEmpty && lines.last.isEmpty) {
      lines.removeLast();
    }
  });

  test('ends with exit code 0 and writes nothing to stderr', () {
    expect(result.exitCode, 0, reason: result.stderr as String);
    expect(result.stderr, isEmpty);
  });

  test('offline: nothing is sent, five writes wait, one is too old', () {
    expect(lines.take(_offline.length), _offline);
  });

  test('online: two requests, the reschedule with the later time', () {
    final received = lines.where((l) => l.contains('backend received'));
    expect(received, _received);
    // The first reschedule was folded into the second by `coalesce`.
    expect(lines.join('\n'), isNot(contains('11:00:00Z')));
  });

  test('online: booking 43 gets no request', () {
    final received = lines.where((l) => l.contains('backend received'));
    expect(received.where((l) => l.contains('id: 43')), isEmpty);
    expect(received.where((l) => l.contains('booking.note')), isEmpty);
  });

  test('online: the listener counts down from three to nothing', () {
    final counts = lines.where((l) => l.contains('not saved yet'));
    expect(counts, _notSaved);
  });

  test('online: the report and the two writes that were dropped', () {
    expect(lines.skip(lines.length - _online.length), _online);
  });

  test('the requests come before the report of their flush', () {
    final report = lines.indexOf(_online.first);
    for (final line in _received) {
      expect(lines.indexOf(line), inInclusiveRange(_offline.length, report));
    }
  });

  test('the listener is told after the flush has made its requests', () {
    // The listener awaits `pending()` before it prints, and the example
    // does not wait for it: its four lines come after both requests and
    // in front of the report. If that order changes, the comment in the
    // example about what a screen would show needs another look.
    final lastRequest = lines.indexOf(_received.last);
    final report = lines.indexOf(_online.first);
    for (final line in _notSaved) {
      expect(lines.indexOf(line), greaterThan(lastRequest));
      expect(lines.indexOf(line), lessThan(report));
    }
  });

  test('nothing else is printed', () {
    expect(lines, [..._offline, ..._received, ..._notSaved, ..._online]);
  });

  test('the example still has the calls the lines come from', () {
    final source = File(_example).readAsStringSync();
    for (final call in [
      'outbox.flush()',
      'outbox.dropExpired()',
      'outbox.pendingByLane()',
      'outbox.changes.listen',
      'outbox.flush(budget: const Duration(seconds: 20))',
      'SendResult.unreachable(',
      'SendResult.discardLane(',
      'outbox.close()',
    ]) {
      expect(source, contains(call), reason: call);
    }
  });
}

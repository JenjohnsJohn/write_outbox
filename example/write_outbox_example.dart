// A booking app that keeps working without a connection: writes go into the
// outbox first and reach the (pretend) backend when it can be reached.
//
// Run with: dart run example/write_outbox_example.dart
import 'package:write_outbox/write_outbox.dart';

Future<void> main() async {
  var online = false;

  Future<SendResult> send(OutboxEntry entry) async {
    if (!online) return const SendResult.unreachable('no connection');
    if (entry.type == 'booking.create' && entry.payload['start'] == null) {
      // Refused for good, and what waits behind it for the same booking
      // is of no use without it: no request for those.
      return const SendResult.discardLane('a booking needs a start time');
    }
    // A real sender makes the request here and passes entry.id as the
    // idempotency key.
    print('  backend received ${entry.type} ${entry.payload}');
    return const SendResult.done();
  }

  // Two reschedules of the same booking that are both still waiting become
  // one request with the later time.
  Map<String, Object?>? coalesce(OutboxEntry waiting, OutboxEntry added) {
    if (waiting.type != 'booking.reschedule') return null;
    if (added.type != 'booking.reschedule') return null;
    return {...waiting.payload, ...added.payload};
  }

  final outbox = Outbox(
    store: InMemoryOutboxStore(),
    send: send,
    coalesce: coalesce,
    // No waiting between attempts, so the example finishes at once.
    backoff: const Backoff(initial: Duration.zero, jitter: 0),
  );

  await outbox.add('booking.create', {
    'id': 42,
    'start': '2026-12-10T09:00:00Z',
  }, lane: 'booking:42');
  await outbox.add('booking.reschedule', {
    'id': 42,
    'start': '2026-12-10T11:00:00Z',
  }, lane: 'booking:42');
  // The user picks another time before the app is online again.
  await outbox.add('booking.reschedule', {
    'id': 42,
    'start': '2026-12-10T14:00:00Z',
  }, lane: 'booking:42');
  await outbox.add('booking.create', {'id': 43}, lane: 'booking:43');
  await outbox.add('booking.note', {
    'id': 43,
    'note': 'Please ring twice',
  }, lane: 'booking:43');
  // Only worth sending until the booking starts - and that was long ago.
  await outbox.add(
    'booking.late',
    {'id': 42, 'minutes': 10},
    lane: 'booking:42',
    expiresAt: DateTime.utc(2026, 12, 10, 9),
  );

  final offline = await outbox.flush();
  print('Offline: $offline');
  if (offline.unreachable) {
    // The flush stopped at the first write; no attempt was counted.
    print('  backend not reached: ${offline.unreachableReason}');
  }

  // The app stays offline and does not flush again. Without a request,
  // take out what is too old by now, so the list below does not keep it.
  for (final gone in await outbox.dropExpired()) {
    print('  not sent in time: ${gone.entry.type}');
  }

  // What a list of bookings would mark as not saved yet.
  print('  unsent per booking: ${await outbox.pendingByLane()}');

  // What a screen would show next to the bookings while they go out.
  outbox.changes.listen((_) async {
    print('  not saved yet: ${(await outbox.pending()).length}');
  });

  online = true;
  // A background task has a limited time: start no request after 20 s.
  final report = await outbox.flush(budget: const Duration(seconds: 20));
  print('Online:  $report');
  for (final dropped in report.dropped) {
    // A write that got too old before this flush would be listed here
    // too, with `expired` set and no reason.
    final why = dropped.expired ? 'too old' : dropped.reason;
    // `behind` is set for a write that went with the one in front of it.
    final how = dropped.behind == null ? '' : ' (not sent, went with it)';
    print('  dropped ${dropped.entry.type}: $why$how');
  }

  await outbox.close();
}

// A booking app that keeps working without a connection: writes go into the
// outbox first and reach the (pretend) backend when it can be reached.
//
// Run with: dart run example/write_outbox_example.dart
import 'package:write_outbox/write_outbox.dart';

Future<void> main() async {
  var online = false;

  Future<SendResult> send(OutboxEntry entry) async {
    if (!online) return const SendResult.retry('no connection');
    if (entry.payload['start'] == null) {
      return const SendResult.discard('a booking needs a start time');
    }
    // A real sender makes the request here and passes entry.id as the
    // idempotency key.
    print('  backend received ${entry.type} ${entry.payload}');
    return const SendResult.done();
  }

  final outbox = Outbox(
    store: InMemoryOutboxStore(),
    send: send,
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
  await outbox.add('booking.create', {'id': 43}, lane: 'booking:43');

  print('Offline: ${await outbox.flush()}');

  // What a screen would show next to the bookings while they go out.
  outbox.changes.listen((_) async {
    print('  not saved yet: ${(await outbox.pending()).length}');
  });

  online = true;
  final report = await outbox.flush();
  print('Online:  $report');
  for (final dropped in report.dropped) {
    print('  dropped ${dropped.entry.type}: ${dropped.reason}');
  }

  await outbox.close();
}

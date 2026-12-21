# write_outbox

[![CI](https://github.com/JenjohnsJohn/write_outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/JenjohnsJohn/write_outbox/actions/workflows/ci.yml)
[![pub package](https://img.shields.io/pub/v/write_outbox.svg)](https://pub.dev/packages/write_outbox)

A small outbox for offline-first Dart and Flutter apps. The app saves a write
(create a booking, update a profile) locally first and shows the result at
once; the outbox delivers it to the backend when that is possible - in order,
with retry and backoff, and with a clear report of what was sent and what was
dropped.

Pure Dart, no dependencies. The core works on every platform Dart runs on;
the optional file store needs `dart:io` (everything except the web).

> Status: on [pub.dev](https://pub.dev/packages/write_outbox) - the badge shows the published version. The API may still change before 1.0.

## What it does

- **Order per lane.** Writes in one lane are delivered in the order they were
  added. A write that has to wait holds back the later writes in its lane and
  nothing else.
- **Retry with backoff.** A failed attempt is tried again after 2 s, 4 s,
  8 s ... up to 5 minutes, with jitter. All of it is configurable.
- **Three outcomes per attempt.** Done, try again later, or never going to
  work - the sender decides, because only it knows what a 409 or a 422 means
  for the app.
- **No silent loss.** A write leaves the outbox only when it was delivered,
  when it is handed back in the flush report with the reason, or when the app
  takes it back itself.
- **Storage is an interface.** Three methods. Included: an in-memory store
  and a file store that survives restarts; anything else (SQLite, a key-value
  box) is a few lines.

## Install

```sh
dart pub add write_outbox
```

## Usage

```dart
import 'package:write_outbox/write_outbox.dart';

final outbox = Outbox(
  store: InMemoryOutboxStore(), // or FileOutboxStore, see below
  send: (entry) async {
    final response = await api.post(
      '/${entry.type}',
      body: entry.payload,
      headers: {'Idempotency-Key': entry.id},
    );
    return switch (response.statusCode) {
      >= 200 && < 300 => const SendResult.done(),
      409 => const SendResult.discard('The time was taken in the meantime'),
      >= 400 && < 500 => SendResult.discard('Refused: ${response.statusCode}'),
      _ => SendResult.retry('HTTP ${response.statusCode}'),
    };
  },
);

// Save the write; the UI can update right away.
await outbox.add(
  'bookings',
  {'serviceId': 'wash', 'start': '2026-12-10T09:00:00Z'},
  lane: 'booking:42',
);

// Deliver what is due.
final report = await outbox.flush();
for (final dropped in report.dropped) {
  // Tell the user, undo the local change, or log it.
  print('${dropped.entry.type} was not saved: ${dropped.reason}');
}
```

A sender that throws (no connection, timeout) counts as "try again later", so
the sender only has to handle the responses it understands.

### When to call `flush`

The outbox does not watch the network or run timers; the app decides when to
deliver. Typical moments:

- when the app starts and when it returns to the foreground,
- right after `add`,
- when the connection comes back,
- at the time `nextDue()` returns, which is the earliest moment a waiting
  write may be tried again.

Calling `flush` while one is running returns the running one, so these
triggers can overlap freely.

`add` and `remove` can be called while a flush runs. A write that is added
then goes out with the next flush; `FlushReport.waiting` counts it, so
`isDrained` is only true when the outbox really is empty. A write that is
replaced or taken back before its turn is sent in its new version, or not at
all.

### Lanes

```dart
await outbox.add('bookings', {...}, lane: 'booking:42');
await outbox.add('bookings/42/reschedule', {...}, lane: 'booking:42');
await outbox.add('profile', {...}, lane: 'profile');
```

If creating booking 42 has to wait, the reschedule waits behind it - sending
it first would fail. The profile update is in another lane and goes out.
Without a lane, every write shares one lane and the outbox is a plain
first-in-first-out queue.

### Replacing a write

```dart
await outbox.add('profile', {'name': 'Jen'}, id: 'profile');
await outbox.add('profile', {'name': 'Jen J.'}, id: 'profile'); // replaces it
```

Adding a write with an `id` that is still in the outbox replaces the earlier
one, so only the latest state is sent. This also holds while a flush is
sending the earlier one: the newer write stays in the outbox whatever the
answer to that request is, and goes out with the next flush. In that case the
backend can see the id twice with different payloads - if it treats a
repeated id as a duplicate, give the newer write its own id and the same
lane instead.

### Taking a write back

```dart
final entry = await outbox.add('booking.create', booking, lane: 'booking:42');
// The user cancels before the app was online again.
final wasWaiting = await outbox.remove(entry.id);
```

`remove` takes a write out of the outbox without sending it and returns
whether it was still waiting. Later writes in its lane are no longer held
back by it.

A request that is already on its way cannot be called back. If the write is
being sent at that moment, it is removed and not tried again, but the backend
may still receive it - the running flush then lists it under `sent` (or
`dropped`) as usual, and the app can follow up, for example with a cancel
request. `false` means the write was no longer in the outbox, so it has been
delivered or dropped before.

### Showing what is not saved yet

```dart
final subscription = outbox.changes.listen((_) async {
  final unsent = (await outbox.pending()).length;
  // "3 changes not saved yet", or hide the note when it is 0.
});
```

`changes` fires each time the writes in the outbox have changed: after `add`,
after a `remove` that found the write, and during a flush after each write
that was delivered, dropped, or tried without success. The event carries no
data - the store already has the change, so the listener reads `pending()`
or `nextDue()` and always gets the current state, also when two changes
come close together.

Listeners run after the outbox has moved on, so a listener may call `add`,
`remove` or `flush` itself. Only changes made through this `Outbox` are
reported. `close()` ends the stream; the outbox keeps working without it.

### A persistent store

`FileOutboxStore` keeps the entries in one file, so writes that were queued
before the app was closed go out after the next start:

```dart
import 'dart:io';

import 'package:write_outbox/file_outbox_store.dart';
import 'package:write_outbox/write_outbox.dart';

final outbox = Outbox(
  // In a Flutter app: a file in getApplicationSupportDirectory().
  store: FileOutboxStore(File('${directory.path}/outbox.jsonl')),
  send: sendToBackend,
);
```

The file holds one JSON object per line. Every change writes the list to a
temporary file and renames it over the old one, so a crash in the middle of a
write leaves the old list or the new one, never half a line. A file that
cannot be read is reported as a `FormatException` and left untouched - it is
not treated as an empty outbox.

It lives in its own library because it imports `dart:io`; the main library
stays usable on the web.

### Your own store

To keep the entries somewhere else, implement `OutboxStore` on top of the
storage the app already has. Entries convert to and from JSON:

```dart
final class PrefsOutboxStore implements OutboxStore {
  PrefsOutboxStore(this.prefs);

  final SharedPreferences prefs;
  static const _key = 'outbox';

  @override
  Future<List<OutboxEntry>> loadAll() async => [
    for (final row in prefs.getStringList(_key) ?? const <String>[])
      OutboxEntry.fromJson(jsonDecode(row) as Map<String, Object?>),
  ];

  @override
  Future<void> put(OutboxEntry entry) async {
    final entries = await loadAll();
    final index = entries.indexWhere((e) => e.id == entry.id);
    index == -1 ? entries.add(entry) : entries[index] = entry;
    await _save(entries);
  }

  @override
  Future<void> remove(String id) async =>
      _save((await loadAll())..removeWhere((e) => e.id == id));

  Future<void> _save(List<OutboxEntry> entries) => prefs.setStringList(
    _key,
    [for (final entry in entries) jsonEncode(entry.toJson())],
  );
}
```

The two rules a store has to keep: `loadAll` returns entries in the order
they were first saved, and `put` with a known id replaces the entry without
moving it. `add` can be called while a flush runs, so a store whose `put` and
`remove` read, change and write back should not let two of them interleave.

## Design decisions

- **At-least-once, not exactly-once.** If the response to a successful request
  is lost, the write is sent again. The entry id never changes between
  attempts so the backend can use it as an idempotency key. Exactly-once
  cannot be promised from the client side, so the package does not pretend.
- **The sender classifies failures, the outbox does not.** Whether a 409 means
  "drop it, the server wins" or "ask the user" is a product decision. The
  outbox only needs to know one of three things: done, later, never.
- **Head-of-line blocking is per lane.** One global queue is safe but lets a
  single stuck write freeze everything; no ordering at all breaks
  create-then-update. Lanes let the app say which writes depend on each other.
- **Giving up is reported, not hidden.** After `maxAttempts` the write is
  returned in `FlushReport.dropped`. Keeping it forever would block its lane
  forever; deleting it quietly would lose user data without a trace.
- **Time and randomness are injected.** `now` and `random` are constructor
  parameters, so the tests check exact retry instants without waiting.
- **The file store rewrites the whole file.** Appending would be cheaper, but
  an outbox also replaces and removes entries, and a half-written line after
  a crash would need a recovery rule. Write-to-temporary-then-rename gives
  all-or-nothing with no recovery code, and the list is short by nature.
- **`changes` says that something changed, not what.** An event with the new
  count would be out of date as soon as a second change follows, and an event
  with the entry would have to say which of five things happened to it. The
  listener asks for what it shows, and asks the store, which is the truth.
- **No connectivity plugin, no timers.** "Online" according to the OS does not
  mean the backend is reachable, and background execution differs per
  platform. The package stays pure Dart and leaves the trigger to the app.

## Limits

- One `Outbox` per store, and one `FileOutboxStore` per file. Two isolates
  flushing the same store at the same time can send a write twice (the
  idempotency key covers that case).
- Payloads should be JSON-encodable; the in-memory store does not check,
  the file store fails on `put` when one is not.
- A flush sends one write at a time. That keeps ordering simple and is fine
  for the handful of writes a phone collects while offline.

## Development

```sh
dart pub get
dart format --output=none --set-exit-if-changed .
dart analyze --fatal-infos
dart test
dart run example/write_outbox_example.dart
dart doc --dry-run
```

CI runs the same steps on the oldest supported SDK and on stable, and a
second job runs [pana](https://pub.dev/packages/pana) - the analysis behind
the pub.dev score - and fails when a point is lost.

## Licence

MIT - see [LICENSE](LICENSE).

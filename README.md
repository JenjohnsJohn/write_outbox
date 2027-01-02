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

> Status: published on [pub.dev](https://pub.dev/packages/write_outbox). The API may still change before 1.0.

## What it does

- **Order per lane.** Writes in one lane are delivered in the order they were
  added. A write that has to wait holds back the later writes in its lane and
  nothing else.
- **Retry with backoff.** A failed attempt is tried again after 2 s, 4 s,
  8 s ... up to 5 minutes, with jitter. All of it is configurable.
- **Listens when the backend says "not now".** The sender can pass on a
  `Retry-After`; the write is then left alone at least that long.
- **Three outcomes per attempt.** Done, try again later, or never going to
  work - the sender decides, because only it knows what a 409 or a 422 means
  for the app.
- **A refused write can take its lane with it.** When the booking itself is
  refused, the notes that wait behind it get no request: the sender says
  so, and all of them come back in the report.
- **No connection is not a failed attempt.** A sender that knows the request
  never got to the backend has a fourth answer. The write keeps its
  attempts, and the flush stops there and does not fail once per lane.
- **No silent loss.** A write leaves the outbox only when it was delivered,
  when it is handed back in the flush report with the reason, or when the app
  takes it back itself.
- **Writes that get too old are not sent.** A write can carry the time
  until which it is worth sending. After that it is handed back - in the
  flush report, or by `dropExpired()` while the app is offline - and no
  request is made.
- **Edits that become one request.** With a coalesce hook, a new write can
  replace or join the write that still waits in front of it, so two edits
  made offline go out as one.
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
the sender only has to handle the responses it understands. A sender that
can tell a missing connection from the rest has a better answer for it, see
[When there is no connection at all](#when-there-is-no-connection-at-all).

The report also lists the writes that were tried and have to wait for
another attempt, each with the reason in `lastError`:

```dart
if (report.failed.isNotEmpty) {
  // "No connection to the server. Your changes are kept and sent later."
  print('not sent: ${report.failed.first.lastError}');
}
```

`failed` only has the writes this flush tried. The ones behind a failed
write in its lane were not tried and are not listed; `waiting` counts them.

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

After a failed attempt a write waits, and a flush leaves it alone until that
time is over. When the app knows better - the connection just came back, or
the user tapped "try again" - ask for the waiting writes as well:

```dart
connection.onRestored.listen((_) => outbox.flush(retryNow: true));
```

The attempt counts like any other. If it fails, the write waits the next,
longer time, so a backend that is still down is not asked more often than
the app has reasons to ask. Keep the plain `flush()` for the other triggers.

### When the app has only so much time

A flush that runs in a background task - WorkManager on Android, a
background refresh or a push on iOS - works against a clock: the platform
ends the task after a time it decides, in the middle of a request if it has
to. Give the flush the time it may use:

```dart
final report = await outbox.flush(budget: const Duration(seconds: 20));
if (report.outOfTime) {
  // Something that was due is still waiting: ask for another run.
}
```

Once that much time has passed since the flush began, it starts no further
request. What that means for the writes:

- A write that was due and was not sent stays exactly as it was. No attempt
  is counted and no waiting time is set, so the next flush takes it first,
  and the order within its lane is the same.
- `report.outOfTime` is `true` when at least one due write was left. It is
  `false` when everything that was due went out, also when the last request
  ran past the time - and writes that wait after a failed attempt were not
  due, so they do not count.
- Writes that are too old (`expiresAt`) are still removed after the time is
  up. That needs no request.
- A request that is on its way is not ended. The budget decides when a
  request may start, not how long one takes; that is the sender's timeout.
  With 30 seconds from the platform and a sender that gives up after 8, a
  budget of 20 leaves room for the last request to finish.

The time is measured with the clock the outbox was created with, from the
moment `flush` is called. A budget of zero or less makes no request. Like
`retryNow`, it applies to the flush it starts: a flush that is already
running is returned as it is.

### When the backend says how long to wait

A backend that is busy or limits requests often says when to come back: a
429 or a 503 response with a `Retry-After` header. Pass that on, and the
write is not tried again before the time is over:

```dart
send: (entry) async {
  final response = await api.post('/${entry.type}', body: entry.payload);
  if (response.statusCode == 429 || response.statusCode == 503) {
    final seconds = int.tryParse(response.headers['retry-after'] ?? '');
    if (seconds != null) {
      return SendResult.retryAfter(
        Duration(seconds: seconds),
        'HTTP ${response.statusCode}',
      );
    }
  }
  // ... the other answers as above
}
```

The time is a lower limit. The write waits the backoff or the time the
backend named, whichever is longer, so a backend that says "1 second" on
every attempt is still asked less and less often. `nextDue()` returns the
later time, and the other lanes go on as usual.

Three things to know:

- `Backoff.max` does not shorten the time. If a backend may ask for an hour
  and the app should not wait that long, limit it in the sender.
- `Retry-After` can also be a date. The package takes a `Duration`; turning
  the header into one is the sender's part.
- `flush(retryNow: true)` skips this waiting time like the others. That
  suits a user who taps "try again". If the backend still says no, the
  attempt counts and the write waits again, the longer of the two times.

### When there is no connection at all

`SendResult.retry` is for a backend that answered badly or not in time. Each
such attempt counts, and after `maxAttempts` of them the write is dropped -
right for a request that keeps failing, wrong for a phone that spent the day
without a signal. When the request did not get as far as the backend, say
so:

```dart
send: (entry) async {
  final Response response;
  try {
    response = await api.post('/${entry.type}', body: entry.payload);
  } on SocketException catch (error) {
    // No network, host not found, connection refused. (dart:io; on the
    // web the HTTP client reports a failed request in its own way.)
    return SendResult.unreachable(error.message);
  }
  // ... the answers as above
}
```

The outbox then does three things differently:

- **The attempt is not counted.** The write stays exactly as it was: same
  `attempts`, same `nextAttemptAt`, same `lastError`. It can be offline for
  a week and still has every attempt left.
- **The flush stops.** The writes of the other lanes would fail the same
  way, so they are not tried - one request that fails fast instead of one
  per lane. What the flush did before that point is in the report as usual.
- **The report says so.** `report.unreachable` is `true` and
  `report.unreachableReason` has the text the sender gave.

```dart
final report = await outbox.flush();
if (report.unreachable) {
  // "You are offline. Your changes are sent when you are back."
}
```

Two things to know:

- Because nothing about the write changes, `nextDue()` still says it is due
  now. Do not answer `unreachable` with another flush at once, or with a
  timer on `nextDue()`: flush again when the connection is back, or when
  the app returns to the foreground.
- Use it only when the backend cannot have received the request. After a
  timeout nobody knows whether it did, so a timeout stays a
  `SendResult.retry` - and a sender that throws still counts as one,
  because the outbox cannot tell a dead connection from a bug.

### When a refused write makes the rest of its lane pointless

A booking is made offline, and the user adds a note to it and moves it by
an hour before the phone is back online. Then the backend refuses the
booking. With `SendResult.discard` the booking is dropped and the lane goes
on: the note and the new time are sent next, to a booking the backend does
not have, and each comes back with its own 404. The sender knows better at
the first answer:

```dart
send: (entry) async {
  final response = await api.post('/${entry.type}', body: entry.payload);
  if (entry.type == 'booking.create' && response.statusCode == 422) {
    return const SendResult.discardLane('The booking was refused');
  }
  // ... the answers as above
}
```

`discardLane` removes the write and every other write of its lane. The
others get no request. All of them are in `report.dropped`, the refused one
first and the rest oldest first, with the same reason; `behind` is set on
the ones that went with it and has the id of the write in front:

```dart
for (final dropped in report.dropped) {
  if (dropped.behind != null) continue; // one message per booking is enough
  print('${dropped.entry.type} was not saved: ${dropped.reason}');
}
```

What is in the lane is decided when the answer is handled, so a write the
user added while the request was on its way goes as well. A write that is
added to the lane after that is a new write and is sent - if the app keeps
a refused record on screen, take it away when the report comes. The other
lanes are not touched.

A write that is given up after `maxAttempts` does not take its lane with
it: nobody said it was wrong, the backend just did not answer. A sender
that wants that for a kind of write can say it itself, with
`entry.attempts` in hand:

```dart
final last = entry.attempts + 1 >= outbox.maxAttempts;
if (last && entry.type == 'booking.create') {
  return const SendResult.discardLane('The booking could not be sent');
}
```

### When a write is given up

After `maxAttempts` failed attempts a write is removed and handed back in
`report.dropped`, next to the writes the sender refused. The two are not
the same news: a refused write was wrong, a given-up one was never
answered. `gaveUp` tells them apart, and `lastError` has what the sender
said about the last attempt:

```dart
for (final dropped in report.dropped) {
  if (dropped.gaveUp) {
    // "Could not be saved after several tries." - and a "try again":
    retryLater.add(dropped.entry);
    log('given up: ${dropped.entry.type}, last error ${dropped.lastError}');
  } else if (!dropped.expired && dropped.behind == null) {
    print('${dropped.entry.type} was not saved: ${dropped.reason}');
  }
}
```

- `reason` still has the sentence it had: `Gave up after 8 attempts: HTTP
  503`. `lastError` is the part after the colon, as the sender passed it to
  `SendResult.retry`, or the text of what it threw; `null` when it gave no
  reason.
- `dropped.entry` is the write as it was before its last attempt, so
  `entry.lastError` is the reason of the attempt before that one.
- To offer the write again, add its type and payload as a new write. It
  starts with no attempts. Give it a new id unless the backend is fine with
  seeing the old one again - it may have received one of the attempts.
- A write the sender answered with `discard` or `discardLane` on its last
  attempt was refused, not given up: `gaveUp` is `false`.

### While a flush runs

`add` and `remove` can be called while a flush runs. A write that is added
then goes out with the next flush; `FlushReport.waiting` counts it, so
`isDrained` is only true when the outbox really is empty. A write that is
replaced or taken back before its turn is sent in its new version, or not at
all.

What decides is the call, not the store: from the moment `remove`,
`removeLane` or `removeAll` is called, the flush starts no request for a
write that call is about, also when the store is still busy and has not
answered the call yet. Only a request that had already started goes through;
`remove` describes what the flush reports for it. A write that is being
taken back no longer holds up the ones behind it in its lane.

What the flush does wait for is the store. It reads the list only when the
store has finished every save and removal it was handed, so while a slow
store is busy with a removal the flush starts no request, in that lane or in
another, and goes on when the store has answered. `FlushReport.waiting` is
counted after that as well: a write whose removal the store has finished is
not in it. When the store fails the removal, the error is the call's, the
write is still in the outbox, and a flush sends it like any other.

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

A "try again" next to one record is about that record. Flush its lane and
leave the rest of the outbox alone:

```dart
final report = await outbox.flush(lane: 'booking:42', retryNow: true);
```

Only the writes of that lane are sent, and only its writes that are too old
are removed; no other lane gets a request. `report.waiting` still counts
every write in the outbox, so ask `pending(lane: 'booking:42')` what is left
for the record. If a flush is already running, that one is returned,
whatever it was started for - await it and call again when the lane has to
be tried.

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

### Merging writes

```dart
final outbox = Outbox(
  store: store,
  send: sendToBackend,
  coalesce: (waiting, added) {
    if (waiting.type != 'profile.update') return null;
    if (added.type != 'profile.update') return null;
    return {...waiting.payload, ...added.payload};
  },
);

await outbox.add('profile.update', {'name': 'Jen'}, lane: 'profile');
await outbox.add('profile.update', {'language': 'en'}, lane: 'profile');
// One write waits: {'name': 'Jen', 'language': 'en'}
```

Replacing by `id` needs the app to know the id and always sends the last
payload alone. The `coalesce` hook covers the other cases: `add` shows it the
write that waits (`waiting`) and the new one (`added`), and it returns the
payload the waiting write should carry from now on, or `null` to keep both.
Returning `added.payload` replaces, returning a combination merges.

The waiting write keeps its id, type, lane and place in the order. `add`
returns it with the new payload, so `remove` with the returned id takes back
the merged write as a whole. `changes` fires once, as for every `add`; the
number of waiting writes stays the same.

The hook is only asked when the result is safe:

- **Only the newest write of the lane.** Merging into an older one would move
  the new write in front of the writes between them.
- **Never a write that is being sent or was tried before.** The backend may
  already have it under its id and would treat the merged one as a repeat.
  The new write is added behind it and goes out as a request of its own;
  later writes can merge into that one.
- **Not a write that is being taken back** with `remove` at that moment.
- **Not when `add` is given an `id`.** That write replaces the write with the
  same id and nothing else.

A flush that starts while a merged payload is still being saved waits for
the store, so the request carries the merged payload and is sent once.

The merged write is saved with the store's ordinary `put`, so it survives a
restart like any other write and a store needs nothing new. The hook itself
is a function and is not saved: pass it again when the outbox is created. It
has to answer at once (it is not asynchronous); when it throws, `add` throws
and nothing is saved.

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

When everything that waits for one thing has to go - the booking was deleted
while its edits were still unsent, the user discards a draft - `removeLane`
takes back every write of a lane in one call:

```dart
final unsent = await outbox.removeLane('booking:42');
```

It returns the writes it took out, oldest first, and an empty list when the
lane had none. Each one is taken back the way `remove` does it, including the
one whose request is on its way. Writes in other lanes stay. A write added to
the lane while the call runs may stay as well, so await the call before
adding to that lane again.

When the user signs out, nothing that waits is theirs to send any more, and
the next person on the device must not have it delivered under another
sign-in. `removeAll` takes back every write, whatever its lane:

```dart
final unsent = await outbox.removeAll();
if (unsent.isNotEmpty) {
  // "3 changes were not saved and are gone."
}
```

It works like `removeLane` for all lanes at once and returns what it took
out, oldest first. The outbox does not ask the user: to warn before the
sign-out, read `pending()` first and call `removeAll` after the answer. A
request that is on its way still cannot be called back, so sign out at the
backend after the call and the flush that was running have finished. The
store itself stays - a `FileOutboxStore` keeps its file, with no writes in
it.

### A write that is only worth sending for a while

Some writes are of no use once a moment has passed: "running 10 minutes
late" after the booking has started, a seat that was held until 18:00. Sent
a day later, when the phone is online again, they do harm or at best
nothing. Give such a write the time:

```dart
await outbox.add(
  'booking.late',
  {'id': 42, 'minutes': 10},
  lane: 'booking:42',
  expiresAt: booking.start,
);
```

From that time on `flush` removes the write without a request and lists it
in `report.dropped`, with `expired` set, so the app can tell it from a
write the backend refused:

```dart
for (final dropped in report.dropped) {
  if (dropped.expired) continue; // nobody needs to hear about this one
  showNotSaved(dropped.entry, dropped.reason);
}
```

- It is dropped wherever it stands: behind a write that waits, and while it
  waits itself after a failed attempt. The writes behind it in the lane go
  on.
- The outbox has no timer. Until a flush runs the write is still in
  `pending()`; `entry.isExpiredAt(DateTime.now())` says which ones a list
  should no longer show. `nextDue()` takes the time into account, so an app
  that flushes at `nextDue()` drops the write on time.
- While the app does not flush - it is offline and waits for the
  connection - `dropExpired()` does the same without a request, see below.
- A request that started before that time is not called back, and its
  answer counts as usual.
- The time is saved with the write (`expiresAt` in `toJson`), so it holds
  after a restart. A file written by an earlier version has no such times
  and is read as before.
- Replacing a write by its `id` replaces the time too, also with none.
- With a coalesce hook, two writes are merged only when they have the same
  time or both have none. The hook is not asked otherwise.

A write without `expiresAt` never gets too old.

An app that is offline has no reason to flush, and then nothing drops the
writes that got too old in the meantime: the "not saved yet" list keeps
showing them. `dropExpired()` removes them without a flush and without a
request:

```dart
for (final gone in await outbox.dropExpired()) {
  showNotSentInTime(gone.entry);
}
```

It returns what `report.dropped` would have listed, oldest first, each with
`expired` set, and `changes` fires for each. A write whose request is on
its way is left alone; its answer decides. When a flush runs at the same
moment, a write is in the flush report or in this list, never in both.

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

For a note next to one record instead of one for the whole app, ask for its
lane:

```dart
final unsent = await outbox.pending(lane: 'booking:42');
// "2 changes of this booking not saved yet"
final next = await outbox.nextDue(lane: 'booking:42');
// "next attempt at 09:00:30", or null when the lane has no writes
```

A list of records that marks the ones with unsent changes would call that
once per row. `pendingByLane()` reads the store once and returns how many
writes wait in each lane:

```dart
final unsent = await outbox.pendingByLane();
// {'booking:42': 2, 'booking:43': 1}
final count = unsent['booking:42'] ?? 0;
```

A lane without writes has no key. The lanes come in the order of their
oldest write, and writes that were added without a lane are counted under
`OutboxEntry.defaultLane`. All three read the store at the moment of the
call; nothing is counted along the way, so they are right after a restart
as well.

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

That keeps the writes, but it also means every `add` and `flush` throws
until something is done about the file - a backup restored half, a disk
that was full, a file another tool wrote into. `recover()` is the way out:

```dart
final store = FileOutboxStore(File('${directory.path}/outbox.jsonl'));

// Once at start, before the first flush.
final recovery = await store.recover();
if (recovery.wasDamaged) {
  // 2 writes kept, 1 line could not be read: "line 3: Unexpected end of input"
  log('outbox: ${recovery.kept} kept, lost ${recovery.unreadable}');
  log('the file as it was: ${recovery.copy!.path}');
}

final outbox = Outbox(store: store, send: sendToBackend);
```

It reads the file line by line, keeps every entry that can be read in its
place, copies the file as it was to `outbox.jsonl.damaged` and then writes
the file again without the lines it could not read. Those lines are in the
answer (`number`, `text`, `problem`) and still in the copy, so nothing is
thrown away; what the app does with them - a log line, a note to the user
that a change was lost - is up to the app. A file without such a line is
not touched, so the call costs one read. Bytes that are not text at all
make the store throw a `FileSystemException` instead of a
`FormatException`; `recover()` handles both.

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

  // The change before this one. Each waits for it, so two never overlap.
  Future<void> _last = Future.value();

  @override
  Future<List<OutboxEntry>> loadAll() async => [
    for (final row in prefs.getStringList(_key) ?? const <String>[])
      OutboxEntry.fromJson(jsonDecode(row) as Map<String, Object?>),
  ];

  @override
  Future<void> put(OutboxEntry entry) => _change((entries) {
    final index = entries.indexWhere((e) => e.id == entry.id);
    index == -1 ? entries.add(entry) : entries[index] = entry;
  });

  @override
  Future<void> remove(String id) =>
      _change((entries) => entries.removeWhere((e) => e.id == id));

  Future<void> _change(void Function(List<OutboxEntry> entries) change) {
    Future<void> run() async {
      final entries = await loadAll();
      change(entries);
      await prefs.setStringList(_key, [
        for (final entry in entries) jsonEncode(entry.toJson()),
      ]);
    }

    // A change that failed has told its caller; the next one still runs.
    return _last = _last.then((_) => run(), onError: (Object _) => run());
  }
}
```

The two rules a store has to keep: `loadAll` returns entries in the order
they were first saved, and `put` with a known id replaces the entry without
moving it.

`put` and `remove` here read the list, change it and write it back, so two
of them must not overlap: each would write its own copy of the list and the
later one would undo the other. It does happen - `add` can be called while
a flush removes what it has just sent, and an app may add two writes
without awaiting the first. That is what `_last` is for: every change
starts when the one before it is done. `FileOutboxStore` does the same. A
store on a database that changes one row per call does not need it.
`test/readme_store_test.dart` runs this class against a stand-in for the
plugin.

`loadAll` may take its time, and may answer with the list as it was when it
was called: where the outbox goes on to send, merge or remove something, it
reads again when a write was saved or taken back through it meanwhile. A
change has to be in the list once the future of its `put` or `remove` has
completed, not earlier - a store may queue its changes and answer a read
from what it has so far, as `FileOutboxStore` does while it writes its
file. The outbox asks for such a list only when the store is done with
every save and removal it was handed. `pending`, `pendingByLane` and
`nextDue` do not wait: they pass on what the store answers, so a write
whose `add` has not completed yet may be missing from them.

## Design decisions

- **At-least-once, not exactly-once.** If the response to a successful request
  is lost, the write is sent again. The entry id never changes between
  attempts so the backend can use it as an idempotency key. Exactly-once
  cannot be promised from the client side, so the package does not pretend.
- **The sender classifies failures, the outbox does not.** Whether a 409 means
  "drop it, the server wins" or "ask the user" is a product decision. The
  outbox only needs to know one of three things: done, later, never.
- **"Unreachable" is the sender's word, not a guess.** A thrown exception
  could be a missing connection or a bug, and an attempt that is never
  counted would keep a broken write in its lane for good. So an exception
  counts as a failed attempt, and only a sender that says `unreachable`
  gets the free pass.
- **Dropping the lane is the sender's word as well.** The outbox knows that
  writes share a lane, not why. Edits of a record that was refused are
  pointless; a "like" behind a failed "like" is not. So a discard keeps the
  lane going unless the sender says `discardLane`, and the outbox never
  decides that from a status code or from giving up.
- **Head-of-line blocking is per lane.** One global queue is safe but lets a
  single stuck write freeze everything; no ordering at all breaks
  create-then-update. Lanes let the app say which writes depend on each other.
- **A budget stops between requests, never inside one.** Ending a request
  from outside would leave nobody knowing whether the backend got it, and
  the write would need a counted attempt it may not deserve. So the flush
  only decides whether the next request starts; how long a request may take
  stays with the sender, which is the code that can cancel it properly.
- **Giving up is reported, not hidden.** After `maxAttempts` the write is
  returned in `FlushReport.dropped`, marked `gaveUp`. Keeping it forever
  would block its lane forever; deleting it quietly would lose user data
  without a trace.
- **Time and randomness are injected.** `now` and `random` are constructor
  parameters, so the tests check exact retry instants without waiting.
- **The file store rewrites the whole file.** Appending would be cheaper, but
  an outbox also replaces and removes entries, and a half-written line after
  a crash would need a recovery rule. Write-to-temporary-then-rename gives
  all-or-nothing with no recovery code, and the list is short by nature.
- **A damaged file is repaired when the app asks, not by itself.** Skipping
  the lines that cannot be read while loading would get the app going again,
  and would lose a user's change without anyone hearing of it. So loading
  stays strict, `recover()` is a call the app makes, its answer lists what
  was lost, and the copy comes before the rewrite.
- **`changes` says that something changed, not what.** An event with the new
  count would be out of date as soon as a second change follows, and an event
  with the entry would have to say which of five things happened to it. The
  listener asks for what it shows, and asks the store, which is the truth.
- **The coalesce hook returns a payload, not an entry.** The id, type and
  lane of a waiting write are what the app and the backend know it by, so a
  merge may not change them. A write that may have reached the backend is
  not merged into at all: a new request is cheaper than a lost edit.
- **A write knows its own last moment.** One age limit for the whole outbox
  would be wrong for most writes: an edit of a profile is good next week, a
  "running late" is not good in an hour. So the time is given per write,
  and it is a point in time and not a duration, because that is what the
  app knows ("until the booking starts").
- **No connectivity plugin, no timers.** "Online" according to the OS does not
  mean the backend is reachable, and background execution differs per
  platform. The package stays pure Dart and leaves the trigger to the app.

## Limits

- One `Outbox` per store, and one `FileOutboxStore` per file. Two isolates
  flushing the same store at the same time can send a write twice (the
  idempotency key covers that case).
- Payloads should be JSON-encodable; the in-memory store does not check,
  the file store fails on `put` when one is not.
- The coalesce hook can change the payload of a waiting write, not its type,
  and it sees one write: the newest of the lane. A create followed by a
  delete does not cancel out by itself; use `remove` for that.
- A flush sends one write at a time. That keeps ordering simple and is fine
  for the handful of writes a phone collects while offline.

## Development

```sh
dart pub get
dart format --output=none --set-exit-if-changed .
dart analyze --fatal-infos
dart test
dart test -p node
dart run example/write_outbox_example.dart
dart doc --dry-run
dart pub publish --dry-run
```

CI runs these steps on stable. On the oldest supported SDK it runs the
analyzer, the tests and the example; the format, the tests compiled to
JavaScript, the docs and the publish check are left to stable.
`dart test -p node` needs [Node.js](https://nodejs.org) and runs every test
that does not need `dart:io`. A second job runs
[pana](https://pub.dev/packages/pana) - the analysis behind the pub.dev
score - and fails when a point is lost.

`dart test` starts the example as well: `test/example_test.dart` reads what
it prints, line for line, so a change of the example's output is made there
too. `test/docs_checks_test.dart` compares the list above with the steps in
`.github/workflows/ci.yml`, and the pana commands in CONTRIBUTING.md with
the second job.

[CONTRIBUTING.md](CONTRIBUTING.md) says what fits the package, how the
tests handle time, and what a pull request needs.

## Licence

MIT - see [LICENSE](LICENSE).

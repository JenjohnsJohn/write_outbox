## 0.10.3

- Fixed: in an app compiled to JavaScript - Flutter web in its default
  build, or `dart compile js` - `add` without an `id` threw a `RangeError`
  ("max must be in range 0 < max ≤ 2^32, was 0"). The random part of the
  id was asked for with `nextInt(1 << 32)`, and in JavaScript that shift
  gives 0. An `add` with an `id` of the app's own worked, and Android,
  iOS, desktop and server apps were not affected: there an `int` has 64
  bits. The ids look the same as before.
- CI now runs the tests compiled to JavaScript as well
  (`dart test -p node`); until now they ran on the Dart VM only, which is
  why this was not seen. The tests of the file store need `dart:io` and
  stay on the VM.
- README, "While a flush runs": a paragraph on what a flush waits for
  while a write is taken back - the store, not the call - and a corrected
  sentence before it. The behaviour is the one of 0.10.2.

## 0.10.2

- Fixed: a write the app took back with `remove` while a flush was busy
  with the write in front of it could still be sent. The call was waiting
  for the store, the flush got to the write first and started its request;
  `remove` answered `true` all the same. It happens with `FileOutboxStore`
  while it writes its file, and with `InMemoryOutboxStore` when `remove`
  is called right after an answer came in. From the call on the flush now
  starts no request for that write.
- The same for `removeLane` and `removeAll`: a flush that is running
  starts no request for a write of the lane, or for any write, while the
  call takes them one by one. Before, it could send the ones the call had
  not got to yet.
- Changed with it: a write that is too old and being taken back at that
  moment is returned by the call and not listed in `FlushReport.dropped`,
  and a `remove` that was called before a flush started on its write
  answers `true` with no request made, where it could answer `false` after
  a delivery.
- A request that had started before the call is not called back, as
  before.
- README: the example store under "Your own store" let two changes
  overlap. Copied as it was, it could lose a write that was added while a
  flush removed another one, bring back a write that had been delivered,
  and keep only the last of several writes added without awaiting each
  one. Its changes now run one after the other, and a test runs the class
  as the README shows it. Nothing in the package itself changed for this;
  an app that copied the example should take the new one.

## 0.10.1

Fixes for a store that answers `loadAll` with the list from before a later
change, as a database can. Only the first of them was seen with a store of
this package.

- Fixed, and this one happens with `FileOutboxStore`: a write the app
  replaced by its id while the store was still busy with an earlier change
  could be sent with the old payload and, when the backend accepted it,
  the new one was removed unsent. The store had the save in its queue and
  answered the flush's read without it. In the same way a write taken
  back at that moment was not found by `remove`, and `removeAll` missed a
  write whose `add` had not completed. The outbox now asks for a list only
  when the store is done with every save and removal it was handed.
  `InMemoryOutboxStore` is not affected.
- A store therefore has to show a change only once the future of its `put`
  or `remove` has completed. Before, a `loadAll` called after `put` was
  called had to show it, which `FileOutboxStore` did not always do.
- An `add` on an outbox with a coalesce hook, `remove`, `removeLane`,
  `removeAll`, `dropExpired` and `flush` wait for a save or removal that
  is still with the store before they read. `add` without the hook reads
  nothing and does not wait.
- Fixed: a flush that was reading a write before its request while the app
  replaced that write by its id sent the old payload and, when the backend
  accepted it, removed the new one. A write the app took back at that
  moment was sent all the same. The flush now reads again and sends the
  write as it is, or not at all.
- Fixed: `remove` answered `true` for a write that a flush delivered while
  `remove` was reading the list, and `changes` fired for it. It answers
  `false`.
- Fixed: a write could come back after `remove` had answered `true`: the
  flush took the write up while `remove` was reading the list, and when
  that attempt failed the write was saved again for another try.
- Fixed: `removeLane` and `removeAll` returned a write as it was before the
  app replaced it by its id while they read, and `removeLane` took a write
  the app had moved to another lane at that moment.
- Fixed: `removeLane` for the old lane of a write that was on its way and
  had just been moved to another lane by its id made the flush treat the
  moved write as taken back: when the backend accepted the request, the
  moved write was removed unsent.
- Fixed: `FlushReport.waiting` did not count a write that was added while
  the flush read the list for that number, and counted one that was taken
  back, so `isDrained` could be wrong in both directions.
- `pending`, `pendingByLane` and `nextDue` are unchanged: they answer with
  what the store answers.

## 0.10.0

- `SendResult.discardLane(reason)`: the backend will never accept this
  write, and the writes behind it in its lane are of no use without it -
  a booking that was refused, with the notes added to it afterwards. The
  write and every other write of its lane are removed; the others get no
  request. With `SendResult.discard` they were sent next, each to a record
  the backend does not have.
- All of them are in `FlushReport.dropped`, the refused write first and
  the others oldest first, with the same reason. The new
  `DroppedEntry.behind` has the id of the refused write on the ones that
  went with it and is `null` on every other dropped write. `changes`
  fires for each.
- The lane is taken as it is in the store when the answer is handled: a
  write added while the request was on its way goes as well, one added
  afterwards is a new write and is sent. A write the app replaced, took
  back or moved to another lane by its id meanwhile is reported in its
  new version, or not at all.
- When the refused write itself was replaced while its request was on its
  way, the answer belongs to the old version and nothing is removed, as
  for every other answer.
- `SendDiscard.lane` says which of the two a result is. No new subtype of
  `SendResult`: code that switches over the subtypes needs no new case.
- A write that is given up after `maxAttempts` still leaves its lane as it
  is.
- Fixed: `removeLane` removed a write that the app had moved to another
  lane by its id while the call was running, and did not list it. Such a
  write now stays.
- `DroppedEntry.gaveUp` is `true` for a write that was dropped because its
  last attempt failed, and `DroppedEntry.lastError` has the reason the
  sender gave for that attempt. Until now such a write could only be told
  from a refused one by the text of `reason`, which is unchanged. Both
  constructor arguments are optional.
- Fixed: with a `coalesce` hook, an `add` that was reading the list of the
  store while the app replaced the waiting write by its id, took it back
  (`remove`, `removeLane`, `removeAll`) or had it dropped (`dropExpired`)
  could merge into the write as it was before and save that: the
  replacement was lost, or the write that was gone came back. The same
  `add` could also join a write in front of one that was added by its id
  meanwhile. It now reads the list again. This needs a store that answers
  `loadAll` with the list from before a later change, as a database can;
  it was not seen with `InMemoryOutboxStore` or `FileOutboxStore`.
- Fixed: with such a store, `dropExpired` could list a write the app took
  back while the list was read, and it now reads again after a `remove`
  as it did after an `add`.

## 0.9.0

- `flush(budget: duration)`: the flush starts no request once that much
  time has passed since it began. For a background task or a push that
  woke the app, where the platform ends the work after a fixed time and a
  flush that is cut off in the middle is worse than one that leaves the
  rest for the next run.
- `FlushReport.outOfTime` is `true` when at least one write that was due
  was left unsent for that reason; `toString()` names it. The constructor's
  new argument is optional.
- A write that was left is not changed: no attempt is counted, no waiting
  time is set, and `nextDue()` still says it is due. The order within its
  lane stays as it is.
- Writes that are too old are still removed after the time is up. That
  needs no request.
- A request that is on its way when the time is up is not ended. The
  budget limits when a request may start, not how long one takes; that is
  the timeout of the sender.
- A budget of zero or less makes no request. A flush that is already
  running is returned as it was started, with or without a budget.
- `flush(lane: 'booking:42')`: only the writes of that lane are sent, and
  only its writes that are too old are removed. For a "try again" next to
  one record. The other lanes get no request and are not changed;
  `FlushReport.waiting` still counts every write in the outbox. It works
  together with `retryNow` and `budget`, and like them it does not change a
  flush that is already running.
- `removeAll()`: takes every write out of the outbox without sending it
  and returns them, oldest first. For a sign-out, where what waits must
  not be delivered under the next sign-in. Each write is taken back the
  way `remove` does it, also the one whose request is on its way, and
  `changes` fires for each.

## 0.8.0

- `SendResult.unreachable([reason])`: the request did not get as far as the
  backend - no connection, host not found, connection refused. Until now a
  sender could only answer `retry`, and a phone that stayed offline long
  enough used up `maxAttempts` and lost the write.
- The write stays exactly as it was: the attempt is not counted, and
  `nextAttemptAt` and `lastError` keep their values. `changes` does not
  fire.
- The flush ends at that write. The lanes behind it are not tried, so an
  offline flush makes one request and not one per lane.
- `FlushReport.unreachable` is `true` for such a flush and
  `FlushReport.unreachableReason` has the sender's text; `toString()` names
  it. `sent`, `dropped` and `failed` have what the flush did before it
  stopped. The constructor's two new arguments are optional.
- `nextDue()` still says such a write is due. Flush again when the
  connection is back, not at once.
- A sender that throws counts as `retry`, as before.
- `SendResult` has a new subtype, `SendUnreachable`. Code that switches over
  every subtype of a `SendResult` needs a case for it.
- `add(..., expiresAt: time)`: a write that is only worth sending until a
  point in time, for example "running late" until the booking starts. From
  that time on `flush` removes it without a request, wherever it stands in
  its lane, and lists it in `FlushReport.dropped` with the new
  `DroppedEntry.expired`.
- `OutboxEntry.expiresAt` has the time and `isExpiredAt(time)` the answer
  for a list that shows what waits. `toJson` writes the time, and
  `fromJson` reads entries without it, so a file of an earlier version
  loads as before. A store that saves the fields in columns of its own
  needs one for `expiresAt`.
- `nextDue()` is the `expiresAt` of a write that gets too old while it
  waits after a failed attempt.
- With a coalesce hook, two writes are merged only when they have the same
  `expiresAt` or both have none.
- `Outbox.dropExpired()`: removes the writes that are too old without a
  flush and returns them as `DroppedEntry` with `expired` set, oldest
  first. For the time the app is offline and does not flush, so a list of
  unsent writes does not keep the ones nobody will send. A write whose
  request is on its way is left alone. A flush that runs at the same time
  and this call never report the same write twice.
- `FileOutboxStore.recover()`: makes a file with lines that cannot be read
  usable again. Until now such a file made every call throw until the app
  deleted it, and the readable writes went with it. `recover()` keeps every
  entry that can be read, copies the file as it was to
  `FileOutboxStore.damagedCopy` (the file's name plus `.damaged`) and then
  writes the file again without the other lines. Its answer, an
  `OutboxFileRecovery`, has `kept`, `wasDamaged`, the `copy` and the
  `unreadable` lines (`UnreadableLine` with `number`, `text`, `problem`).
  A file that can be read is not touched. Loading stays as strict as it
  was.
- `FlushReport.toString()` says how many of the dropped writes were too
  old: `dropped: 2 (1 expired)`.

## 0.7.0

- `SendResult.retryAfter(wait, [reason])`: the attempt failed and the
  backend said how long to stay away, for example with `Retry-After` on a
  429 or a 503 response. The write is not tried again before that time is
  over.
- `wait` is a lower limit. The write waits the time the backoff gives or
  `wait`, whichever is longer, so a backend that answers "1 second" every
  time is still asked less and less often. `Backoff.max` does not shorten
  `wait`, and jitter does not move it.
- The attempt counts like any other failed one: it is in
  `FlushReport.failed`, it counts towards `maxAttempts`, and
  `flush(retryNow: true)` skips the waiting time.
- `SendRetry.after` has the time, or `null` for a plain
  `SendResult.retry`, which behaves as before.
- `Outbox.removeLane(lane)` takes every write of a lane out of the outbox
  without sending it and returns the writes that were still waiting. For a
  record that is deleted while its edits are unsent, so the app does not
  have to keep the id of each write. Each write is taken back the way
  `remove` does it; a request that is on its way cannot be called back.
- `pending(lane: ...)` has the waiting writes of one lane, and
  `nextDue(lane: ...)` the time that lane is tried next (`null` when it has
  no writes). For a note next to one record: "2 changes of this booking not
  saved yet". Without the argument both behave as before.
- `pendingByLane()` returns how many writes wait in each lane, with one
  read of the store. For a list that marks the records with unsent changes.
  A lane without writes has no key.

## 0.6.0

- `flush(retryNow: true)` also tries the writes whose waiting time after a
  failed attempt is not over. For the moment the app knows a request can get
  through again: the connection came back, or the user tapped "try again".
- Such an attempt counts like any other. When it fails the write waits the
  next, longer time, and it is dropped after `maxAttempts` failed attempts.
  The order within a lane does not change.
- A flush that is already running is returned as it was started and does
  not begin to skip waiting times halfway.
- `flush()` without the argument behaves as before.
- `FlushReport.failed`: the writes a flush tried without success and kept
  for another attempt, as they were saved afterwards (`lastError`,
  `attempts`, `nextAttemptAt`). Before, a report with nothing sent looked
  the same whether the backend was down or nothing was due.
- `FlushReport.toString()` names the number of failed writes. The
  constructor's new `failed` argument is optional.

## 0.5.0

2026-12-21

- `Outbox(coalesce: ...)`: a hook that lets a new write replace or join the
  write that still waits in front of it, so two edits of the same record
  made offline go out as one request. `add` calls it with the newest waiting
  write of the lane and the new write; it returns the payload the waiting
  write should carry, or `null` to keep both. See `OutboxCoalescer`.
- The waiting write keeps its id, type, lane and place in the order. `add`
  returns it with the new payload, and `changes` fires once.
- The hook is not asked about a write that is being sent, was tried before
  or is being taken back, and not when `add` is given an `id`. The new write
  is then added behind the waiting one, as before.
- A flush that starts while a merged payload is being saved waits for the
  store and sends the merged payload once.
- Nothing changes for an outbox without the hook, and a store needs no new
  method: the merged write is saved with `put`.

## 0.4.0

- `Outbox.changes`: a stream that fires each time the writes in the outbox
  have changed - after `add`, after a `remove` that found the write, and
  during a flush after each write that was delivered, dropped, or tried
  without success. An app can show "3 changes not saved yet" without asking
  after every call. The event carries no data; read `pending()` or
  `nextDue()` in the listener.
- `Outbox.close()` ends that stream. The outbox keeps working afterwards.

## 0.3.2

- Docs: `OutboxStore` said that a store is only ever called from one flush
  at a time. `add` and `remove` may call it while a flush is waiting for the
  backend; the interface now says so, and what that means for a store.
- Docs: `InMemoryOutboxStore()` has a doc comment.
- CI checks the generated API docs and the pub.dev score.

## 0.3.1

- Fix: a write that was replaced (`add` with the same `id`) while the flush
  was busy with an earlier write was sent in its old version, and the newer
  one was then lost. A write that was taken back at that point was sent
  anyway. The flush now reads each write again right before it sends it.
- Fix: `FlushReport.waiting` and `isDrained` left out writes that were added
  during the flush, and still counted waiting writes that were taken back.

## 0.3.0

- `Outbox.remove(id)`: takes a write out of the outbox before it was
  delivered (the user undoes something that was done offline) and returns
  whether it was still waiting. The rest of its lane is no longer held back.
- A write that is removed while a flush is sending it is not put back or
  tried again when that attempt fails.

## 0.2.1

- Fix: a write that was replaced (`add` with the same `id`) while a flush was
  sending the earlier version could be lost - the flush removed it, or put
  the old payload back, once the request had finished. The newer write now
  stays in the outbox and goes out with the next flush.

## 0.2.0

- `FileOutboxStore`: a store that keeps the entries in one file (one JSON
  object per line), so queued writes survive a restart. Saves are
  all-or-nothing (temporary file, then rename) and run one after the other.
  Import `package:write_outbox/file_outbox_store.dart`; it needs `dart:io`.
- A file that cannot be read is reported and left as it is.

## 0.1.0

- First version: `Outbox` with `add`, `flush`, `pending` and `nextDue`.
- Delivery in order per lane; a write that has to wait holds back only its own lane.
- Retry with exponential backoff and jitter (`Backoff`), a limit on attempts, and
  a report of every write that was sent or dropped.
- `OutboxStore` interface with an in-memory implementation; entries convert to
  and from JSON for stores that persist them.

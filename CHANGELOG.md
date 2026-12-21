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

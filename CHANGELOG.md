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

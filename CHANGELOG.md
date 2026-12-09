## 0.1.0

- First version: `Outbox` with `add`, `flush`, `pending` and `nextDue`.
- Delivery in order per lane; a write that has to wait holds back only its own lane.
- Retry with exponential backoff and jitter (`Backoff`), a limit on attempts, and
  a report of every write that was sent or dropped.
- `OutboxStore` interface with an in-memory implementation; entries convert to
  and from JSON for stores that persist them.

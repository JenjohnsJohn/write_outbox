# Security

## Supported versions

Fixes go into the newest release on [pub.dev](https://pub.dev/packages/write_outbox). Older
versions do not get patches; the package is below 1.0 and has no dependencies, so moving to the
newest version is the fix.

## What counts

The package keeps writes an app could not deliver yet and hands them to the app's own sender later.
These are security problems here:

- a write the app took back with `remove`, or that was dropped, is handed to the sender again;
- a type, lane, id or payload that makes `FileOutboxStore` lose or change **other** entries of the
  file, or write outside the file it was given and its `.tmp` neighbour;
- input that makes `add`, `flush` or a store run without end or use memory out of proportion to
  the number of waiting writes.

These are not, because the package says so and the app decides:

- **The same write reaching the backend twice.** Delivery is at-least-once; the entry id is there
  to be used as an idempotency key.
- **Payloads are saved as they are.** `FileOutboxStore` writes plain JSON into the file the app
  names and does not encrypt it. Keep tokens and passwords out of payloads - the sender can add
  them when the request is made - and pick a directory other apps cannot read.
- **What the sender does with a write**: transport, authentication and what the backend accepts.

A write that is sent in the wrong order, a retry time that is off or a `changes` event that is
missing is a bug. Please use the bug report form for those.

## Reporting

Please do not put the details in a public issue.

1. If the repository shows **Report a vulnerability** under the *Security* tab, use it. The report
   is private.
2. Otherwise open an issue titled "Security report" with no details. You get an answer there with a
   private way to send them.

Please include the package version, the store you use, and the calls (with a fixed `now` and
`random` if timing matters) that show the problem. You can expect a first answer within a week. A
confirmed problem is fixed in a new release, and the changelog entry names the reporter if they
want that.

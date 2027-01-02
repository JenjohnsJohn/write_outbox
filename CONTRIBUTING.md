# Contributing

Thanks for looking. This is a small package with one job: keep the writes an
app could not deliver yet, and hand them to the app's own sender later, in
order. Fixes, tests for cases that are not covered and clearer docs are
welcome.

## Before you write code

- **A bug** - please use the
  [bug report form](https://github.com/JenjohnsJohn/write_outbox/issues/new?template=bug_report.yml).
  The calls in order, with a fixed `now` and `random`, are usually all it
  takes to turn a report into a failing test.
- **A security problem** - see [SECURITY.md](SECURITY.md), not a public issue.
- **A new feature** - open an issue first and describe the app that needs it:
  what the user did, what was waiting, what should have been sent. The package
  is kept small on purpose, and a short talk before the code saves a pull
  request that cannot be merged.

## What does not fit

The README explains these under "Design decisions" and "Limits". A pull
request that changes one of them needs a reason that is stronger than the one
given there.

- **Dependencies.** The package has none and stays pure Dart. A store for
  drift, Hive, sqflite or shared_preferences belongs in the app or in a
  package of its own; `OutboxStore` has three methods for that reason.
- **Connectivity checks, timers, background work.** The app decides when to
  call `flush`.
- **Deciding what a failure means.** The sender answers done, later or never.
  The outbox does not read status codes.
- **Exactly-once delivery.** It cannot be promised from the client, so
  nothing in the API or the docs should suggest it.

## Setting up

Dart 3.10 or newer; no Flutter needed.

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

CI runs these steps on stable, and the analyzer, the tests and the example
on Dart 3.10 too, so please do not use a language feature or a core library
member that is newer than 3.10. `dart test -p node` runs the tests compiled
to JavaScript and needs [Node.js](https://nodejs.org); without it, leave
the step to CI. The last step uploads nothing; it only says
whether the package could be published. A second job runs
[pana](https://pub.dev/packages/pana) and fails when the package would lose
a point of its pub.dev score.

To see the score before a pull request, with the version of pana CI has
pinned:

```sh
dart pub global activate pana 0.23.19
dart pub global run pana --no-warning --exit-code-threshold 0 .
```

The second command ends with exit code 0 only when no point is lost.
`test/docs_checks_test.dart` compares both lists with the workflow, so a
new pana version is written in the workflow and here in one change.

## Tests

Every change in behaviour comes with a test that fails without it.

- **No real time.** Pass `now` and `random` to the `Outbox`, use a `Backoff`
  with `jitter: 0`, and move the clock by assigning to a variable. A test
  names the exact instant a write is due; it never waits for it.
  `test/retry_after_test.dart` shows the pattern.
- **Overlapping calls are the interesting ones.** An `add`, `remove` or
  `flush` while a flush is waiting for the sender is where the bugs have
  been. Hold the sender open with a `Completer`, make the second call, then
  complete it.
- **Both stores.** What an `Outbox` does is tested with
  `InMemoryOutboxStore`. A change to what an entry saves also needs a test
  in `test/outbox_entry_test.dart` that reads a row as the version before
  wrote it: an app that updates the package still has its old file.
  Calls that overlap a flush are run on `FileOutboxStore` too, in
  `test/take_back_file_store_test.dart`: there the file is really being
  written while the flush goes on, and a second store reads it afterwards.
- **The web.** The main library has to work compiled to JavaScript, where
  an `int` is a double: a shift works on 32 bits (`1 << 32` is 0) and
  whole numbers are exact up to 2^53 only. CI runs the tests that way too.
  A test that needs `dart:io` - the file store, a temporary folder, a
  process - says so, with `@TestOn('vm')` for a whole file or
  `testOn: 'vm'` for a group, or it fails there. `test/new_id_test.dart`
  is the test of the one place that went wrong this way.
- **The order within a lane** is the promise most apps rely on. When a change
  touches `flush`, check the order of the sender's calls and not only the
  final state of the store.
- **The example is tested.** `test/example_test.dart` starts
  `example/write_outbox_example.dart` and compares what it prints, line for
  line. When a change makes the example print something else, change the
  expected lines in the same pull request. The file runs on the Dart VM
  only, because it starts a process.

## The public API

- Everything public has a doc comment (`public_member_api_docs` is on), and
  it says what the caller can rely on rather than how it is done.
- The package is below 1.0, so a minor version may break. Still, prefer an
  addition with a default that keeps today's behaviour: a new named
  parameter, a new factory on `SendResult`, a new getter on `FlushReport`.
- `OutboxStore` is implemented by apps. A new method there breaks every one
  of them, so it needs an issue first.
- `OutboxEntry.toJson` is a file format. New fields are optional when read;
  existing ones keep their name and meaning.

## Pull requests

- One change per pull request, on a branch, with
  [Conventional Commits](https://www.conventionalcommits.org/) messages
  (`feat:`, `fix:`, `docs:`, `test:`, `chore:`).
- A change users will notice gets a line in `CHANGELOG.md` under the version
  that is not released yet, and the README is updated in the same pull
  request. If the newest entry is already on pub.dev, start a new one and
  raise `version` in `pubspec.yaml`.
- Say in the description what you ran and anything you could not check.

Releases are made by the maintainer: a tag `v<version>` on `main` starts the
publish workflow.

## Licence

By contributing you agree that your contribution is licensed under the
[MIT licence](LICENSE).

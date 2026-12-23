<!--
Thanks for the pull request. Short answers are fine, and anything that does
not apply can go. CONTRIBUTING.md has the background for the list below.
-->

## What changes

<!-- What the outbox does differently, seen from an app that uses it. -->

## Why

<!-- The case that went wrong or was awkward before. A linked issue is enough. -->

## Checked

- [ ] `dart format .`, `dart analyze --fatal-infos` and `dart test` are clean
- [ ] A change in behaviour has a test that fails without it
- [ ] The tests use a fixed `now` and `random` and do not wait for real time
- [ ] If `add`, `remove` or `flush` behave differently while a request is on
      its way, there is a test for that moment
- [ ] `OutboxStore` and the fields of `OutboxEntry.toJson` are as they were,
      or the change is named above
- [ ] README and doc comments say what the code does now
- [ ] `CHANGELOG.md` has a line under the version that is not released yet

## Not checked

<!-- Anything you could not run or are unsure about. "Nothing" is a fine answer. -->

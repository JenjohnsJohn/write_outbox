/// A file-backed store for `package:write_outbox`.
///
/// Kept apart from the main library because it needs `dart:io`, which is not
/// available on the web. Import it next to `write_outbox.dart`:
///
/// ```dart
/// import 'package:write_outbox/file_outbox_store.dart';
/// import 'package:write_outbox/write_outbox.dart';
/// ```
library;

export 'src/file_outbox_store.dart';

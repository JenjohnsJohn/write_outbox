/// An outbox for offline-first apps: queue writes, deliver them later.
///
/// Start with [Outbox].
library;

export 'src/backoff.dart';
export 'src/in_memory_outbox_store.dart';
export 'src/outbox.dart';
export 'src/outbox_entry.dart';
export 'src/outbox_store.dart';
export 'src/send_result.dart';

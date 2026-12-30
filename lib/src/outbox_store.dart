import 'outbox_entry.dart';

/// Where the outbox keeps its entries.
///
/// Implement this on top of whatever the app already uses to persist data
/// (a SQLite table, a key-value box, a file). `OutboxEntry.toJson` and
/// `OutboxEntry.fromJson` do the conversion.
///
/// Only one flush uses a store at a time, but `Outbox.add` and
/// `Outbox.remove` may call it while that flush is waiting for the backend.
/// A store whose [put] and [remove] read, change and write back has to run
/// them one after the other, the way `FileOutboxStore` does.
///
/// [loadAll] may answer with the entries as they were when it was called;
/// the outbox reads again when it saved or removed one meanwhile. A change
/// has to be in the list once the future of its [put] or [remove] has
/// completed, not earlier: where the outbox goes on to act on a list, it
/// asks for it only when the store is done with what it was handed.
abstract interface class OutboxStore {
  /// All entries, in the order in which they were first saved.
  Future<List<OutboxEntry>> loadAll();

  /// Saves [entry]. An entry with the same id is replaced and keeps its
  /// place in the order.
  Future<void> put(OutboxEntry entry);

  /// Removes the entry with [id]. Does nothing when there is none.
  Future<void> remove(String id);
}

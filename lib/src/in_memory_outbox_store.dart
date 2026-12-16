import 'outbox_entry.dart';
import 'outbox_store.dart';

/// An [OutboxStore] that forgets everything when the app stops.
///
/// Useful in tests and examples, and as a reference for a persistent store.
final class InMemoryOutboxStore implements OutboxStore {
  /// Creates an empty store.
  InMemoryOutboxStore();

  // A map literal keeps insertion order, and replacing a value keeps the
  // key's place - exactly the ordering the interface asks for.
  final Map<String, OutboxEntry> _entries = {};

  @override
  Future<List<OutboxEntry>> loadAll() async => List.of(_entries.values);

  @override
  Future<void> put(OutboxEntry entry) async => _entries[entry.id] = entry;

  @override
  Future<void> remove(String id) async => _entries.remove(id);
}

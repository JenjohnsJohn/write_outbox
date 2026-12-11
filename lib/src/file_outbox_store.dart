import 'dart:convert';
import 'dart:io';

import 'outbox_entry.dart';
import 'outbox_store.dart';

/// An [OutboxStore] that keeps its entries in one file, so they survive a
/// restart of the app.
///
/// The file holds one JSON object per line, in delivery order. Every change
/// writes the whole list to a temporary file next to it and then renames
/// that over the old one, so a crash in the middle of a write leaves either
/// the old list or the new one - never half a line.
///
/// Rewriting the file on every change is fine for the number of writes a
/// phone collects while offline (tens, not tens of thousands). For more,
/// implement [OutboxStore] on a database.
///
/// A change that cannot be saved (disk full, a payload that is not JSON)
/// throws and is not kept in memory either, so the store never claims more
/// than the file holds.
///
/// Use one store per file, and one file per outbox.
final class FileOutboxStore implements OutboxStore {
  /// Creates a store that reads and writes [file].
  ///
  /// The file and its directory are created with the first entry; a file
  /// that does not exist yet is an empty outbox.
  FileOutboxStore(this.file);

  /// The file the entries are kept in.
  final File file;

  // The file is read once. After that this map is the truth and the file is
  // its copy; a map literal keeps insertion order, and replacing a value
  // keeps the key's place.
  Future<Map<String, OutboxEntry>>? _loading;

  // Changes run one after the other, so two that overlap (an `add` during a
  // flush) cannot write the temporary file at the same time.
  Future<void> _lastChange = Future.value();

  @override
  Future<List<OutboxEntry>> loadAll() async => List.of((await _load()).values);

  @override
  Future<void> put(OutboxEntry entry) => _change((entries) {
    entries[entry.id] = entry;
    return true;
  });

  @override
  Future<void> remove(String id) =>
      _change((entries) => entries.remove(id) != null);

  /// Applies [change] to the entries and saves them when it returns `true`.
  Future<void> _change(bool Function(Map<String, OutboxEntry>) change) {
    Future<void> run() async {
      final entries = await _load();
      if (!change(entries)) return;
      try {
        await _write(entries);
      } catch (_) {
        // The file still has the old list. Forget the map so memory and
        // file agree again: the caller gets the error, and the change is
        // really not there.
        _loading = null;
        rethrow;
      }
    }

    // A change that failed must not stop the ones after it.
    final result = _lastChange.then((_) => run(), onError: (_) => run());
    _lastChange = result;
    return result;
  }

  Future<Map<String, OutboxEntry>> _load() => _loading ??= _read();

  Future<Map<String, OutboxEntry>> _read() async {
    final entries = <String, OutboxEntry>{};
    try {
      if (!file.existsSync()) return entries;
      for (final line in await file.readAsLines()) {
        if (line.trim().isEmpty) continue;
        final row = jsonDecode(line);
        if (row is! Map<String, Object?>) {
          throw FormatException('Not an outbox entry', line);
        }
        final entry = OutboxEntry.fromJson(row);
        entries[entry.id] = entry;
      }
      return entries;
    } catch (_) {
      // Do not remember a failed read: the next call tries again instead
      // of treating a damaged file as an empty outbox and overwriting it.
      _loading = null;
      rethrow;
    }
  }

  Future<void> _write(Map<String, OutboxEntry> entries) async {
    final lines = StringBuffer();
    for (final entry in entries.values) {
      lines.writeln(jsonEncode(entry.toJson()));
    }
    await file.parent.create(recursive: true);
    final temporary = File('${file.path}.tmp');
    await temporary.writeAsString(lines.toString(), flush: true);
    await temporary.rename(file.path);
  }
}

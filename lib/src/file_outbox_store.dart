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
/// A file with a line that cannot be read makes every call throw and is
/// left as it is. [recover] is the way out: it keeps the lines that can be
/// read and puts a copy of the file aside.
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

  /// Makes a file with lines that cannot be read usable again.
  ///
  /// Reads the file line by line and keeps every entry that can be read, in
  /// the order of the file. When a line cannot be read - half a line, text
  /// that is not JSON, JSON that is not an entry, bytes that are not UTF-8 -
  /// the file as it was is first copied to [damagedCopy], and then the file
  /// is written again with the readable entries only. From then on the
  /// store works as usual.
  ///
  /// The answer says how many entries were kept and lists the lines that
  /// were not, so the app can log them or tell the user that changes were
  /// lost. Nothing is thrown away: the lines are still in the copy. An
  /// older copy from an earlier recovery is replaced.
  ///
  /// A file without such a line is not touched, and neither is a file that
  /// does not exist. So an app can call this once at start, before the
  /// first `Outbox.flush`, or only after a [FormatException].
  ///
  /// Throws a [FileSystemException] when the file cannot be read, copied or
  /// written at all; the file is then as it was.
  Future<OutboxFileRecovery> recover() {
    Future<OutboxFileRecovery> run() async {
      if (!file.existsSync()) return const OutboxFileRecovery(kept: 0);
      final entries = <String, OutboxEntry>{};
      final unreadable = <UnreadableLine>[];
      var number = 0;
      for (final bytes in _splitLines(await file.readAsBytes())) {
        number++;
        try {
          final line = utf8.decode(bytes);
          if (line.trim().isEmpty) continue;
          final entry = _parse(line);
          entries[entry.id] = entry;
        } on FormatException catch (problem) {
          unreadable.add(
            UnreadableLine(
              number: number,
              text: utf8.decode(bytes, allowMalformed: true),
              problem: problem.message,
            ),
          );
        }
      }
      if (unreadable.isEmpty) return OutboxFileRecovery(kept: entries.length);

      // The copy comes first: if the rewrite fails, or the app is closed
      // in between, both files still have every line.
      final copy = await file.copy(damagedCopy.path);
      try {
        await _write(entries);
      } catch (_) {
        _loading = null;
        rethrow;
      }
      _loading = Future.value(entries);
      return OutboxFileRecovery(
        kept: entries.length,
        unreadable: List.unmodifiable(unreadable),
        copy: copy,
      );
    }

    // In line with the changes, so a `put` never writes between the read
    // and the rewrite.
    final result = _lastChange.then((_) => run(), onError: (_) => run());
    _lastChange = result.then<void>((_) {}, onError: (_) {});
    return result;
  }

  /// Where [recover] puts the copy of a file it had to rewrite: next to
  /// [file], with `.damaged` after its name.
  File get damagedCopy => File('${file.path}.damaged');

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
        final entry = _parse(line);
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

  static OutboxEntry _parse(String line) {
    final row = jsonDecode(line);
    if (row is! Map<String, Object?>) {
      throw FormatException('Not an outbox entry', line);
    }
    return OutboxEntry.fromJson(row);
  }

  /// The lines of a file as bytes, without their line ends (`\n` or
  /// `\r\n`), so one line with bad bytes does not spoil its neighbours.
  static Iterable<List<int>> _splitLines(List<int> bytes) sync* {
    var start = 0;
    for (var i = 0; i <= bytes.length; i++) {
      if (i < bytes.length && bytes[i] != 0x0A) continue;
      var end = i;
      if (end > start && bytes[end - 1] == 0x0D) end--;
      yield bytes.sublist(start, end);
      start = i + 1;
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

/// What [FileOutboxStore.recover] found, and what it did about it.
final class OutboxFileRecovery {
  /// Creates the answer of a recovery.
  const OutboxFileRecovery({
    required this.kept,
    this.unreadable = const [],
    this.copy,
  });

  /// How many entries could be read. They are what the outbox holds now.
  final int kept;

  /// The lines that could not be read, in the order of the file. Empty
  /// when the file was fine.
  final List<UnreadableLine> unreadable;

  /// The copy of the file as it was before it was written again, or `null`
  /// when nothing had to be done.
  final File? copy;

  /// Whether the file had a line that could not be read.
  bool get wasDamaged => unreadable.isNotEmpty;

  @override
  String toString() => wasDamaged
      ? 'OutboxFileRecovery(kept: $kept, unreadable: ${unreadable.length}, '
            'copy: ${copy?.path})'
      : 'OutboxFileRecovery(kept: $kept, nothing unreadable)';
}

/// A line of the file that [FileOutboxStore.recover] could not read.
final class UnreadableLine {
  /// Creates the description of one line.
  const UnreadableLine({
    required this.number,
    required this.text,
    required this.problem,
  });

  /// The number of the line in the file, starting at 1.
  final int number;

  /// The line as text. Bytes that are not UTF-8 show as U+FFFD.
  final String text;

  /// What is wrong with it, in the words of the parser.
  final String problem;

  @override
  String toString() => 'line $number: $problem';
}

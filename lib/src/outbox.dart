import 'dart:async';
import 'dart:math' as math;

import 'backoff.dart';
import 'outbox_entry.dart';
import 'outbox_store.dart';
import 'send_result.dart';

/// Queues writes and delivers them when the backend can be reached.
///
/// ```dart
/// final outbox = Outbox(store: InMemoryOutboxStore(), send: sendToBackend);
/// await outbox.add('booking.create', {'serviceId': 'wash', 'start': start});
/// final report = await outbox.flush();
/// ```
///
/// [remove] takes a write back before it was delivered. [changes] tells the
/// app when the list of waiting writes is no longer what it was.
///
/// The outbox does not watch the network itself. Call [flush] when it makes
/// sense for the app: at start-up, when the connection comes back, after
/// [add], and at the time [nextDue] returns.
final class Outbox {
  /// Creates an outbox on top of [store] that delivers with [send].
  ///
  /// A write is dropped after [maxAttempts] failed attempts. [now] and
  /// [random] exist so tests can control time and jitter.
  Outbox({
    required OutboxStore store,
    required OutboxSender send,
    this.backoff = const Backoff(),
    this.maxAttempts = 8,
    DateTime Function() now = DateTime.now,
    math.Random? random,
  }) : _store = store,
       _send = send,
       _now = now,
       _random = random ?? math.Random() {
    if (maxAttempts < 1) {
      throw RangeError.range(maxAttempts, 1, null, 'maxAttempts');
    }
  }

  /// How long a write waits after each failed attempt.
  final Backoff backoff;

  /// A write is dropped once this many attempts have failed.
  final int maxAttempts;

  final OutboxStore _store;
  final OutboxSender _send;
  final DateTime Function() _now;
  final math.Random _random;
  final StreamController<void> _changes = StreamController.broadcast();

  Future<FlushReport>? _running;
  int _idCounter = 0;

  // The id of the write a flush is sending right now, and what the app did
  // to that write while the request was on its way: [add] replaced it or
  // [remove] took it back. The later of the two counts.
  String? _sendingId;
  bool _replacedWhileSending = false;
  bool _removedWhileSending = false;

  /// Fires each time the writes in the outbox have changed.
  ///
  /// That is after [add] and after a [remove] that found the write, and
  /// during [flush] after each write that was delivered, dropped, or tried
  /// without success - a failed attempt changes the entry's
  /// [OutboxEntry.attempts], [OutboxEntry.nextAttemptAt] and
  /// [OutboxEntry.lastError]. A flush that had nothing to send does not
  /// fire.
  ///
  /// The event carries no data. The store has the change when it fires, so
  /// read [pending] or [nextDue] in the listener:
  ///
  /// ```dart
  /// outbox.changes.listen((_) async {
  ///   final unsent = (await outbox.pending()).length;
  ///   // show "3 changes not saved yet"
  /// });
  /// ```
  ///
  /// Listeners are called after the outbox has moved on, never in the
  /// middle of [add], [remove] or [flush], so a listener may call any of
  /// them. Any number of listeners can subscribe; one that subscribes later
  /// is not told about earlier changes. Only changes made through this
  /// outbox are reported, not what other code does to the store.
  Stream<void> get changes => _changes.stream;

  /// Ends [changes]: its listeners get a done event and nothing after it.
  ///
  /// Call this when the outbox is no longer shown or used, for example when
  /// the user signs out. The outbox itself needs no closing; [add],
  /// [remove] and [flush] keep working afterwards, without events.
  Future<void> close() => _changes.close();

  /// Saves a write for delivery and returns its entry.
  ///
  /// Writes in the same [lane] are delivered in the order they were added,
  /// and a write that has to wait holds back the later ones in its lane.
  /// Use one lane per thing whose writes depend on each other (for example
  /// `booking:42`), so a failing write does not hold up unrelated ones.
  ///
  /// Pass [id] when the app already has an identifier for the write;
  /// adding the same id again replaces the earlier entry.
  ///
  /// When the earlier entry is being sent at that moment, the new one stays
  /// in the outbox whatever the answer to that request is, and the next
  /// [flush] sends it. The backend can then see the same id twice with
  /// different payloads; give the newer write its own id (and the same
  /// [lane]) when the backend treats a repeated id as a duplicate.
  Future<OutboxEntry> add(
    String type,
    Map<String, Object?> payload, {
    String lane = OutboxEntry.defaultLane,
    String? id,
  }) async {
    final entry = OutboxEntry(
      id: id ?? _newId(),
      type: type,
      payload: Map.unmodifiable(payload),
      createdAt: _now().toUtc(),
      lane: lane,
    );
    // Set before the store is called: the answer to the request may arrive
    // while the store is still saving, and the flush must not remove or
    // overwrite the entry that is being saved here.
    if (entry.id == _sendingId) {
      _replacedWhileSending = true;
      _removedWhileSending = false;
    }
    await _store.put(entry);
    _changed();
    return entry;
  }

  /// Takes the write with [id] out of the outbox without sending it, and
  /// returns whether it was still waiting.
  ///
  /// Use this when the user undoes something before it was delivered, for
  /// example cancels a booking that was made offline. Later writes in the
  /// same lane are no longer held back by it.
  ///
  /// A request that is already on its way cannot be called back. When the
  /// write is being sent at that moment, it is removed and will not be
  /// tried again, but the backend may still receive it; the [flush] that is
  /// running then lists it under [FlushReport.sent] or
  /// [FlushReport.dropped] as usual. A failed attempt is not reported,
  /// because the app has already taken the write back.
  Future<bool> remove(String id) async {
    // Set before the store is called, for the same reason as in [add]: the
    // flush must not put the write back while it is being removed here.
    if (id == _sendingId) {
      _removedWhileSending = true;
      _replacedWhileSending = false;
    }
    final waiting = (await _store.loadAll()).any((entry) => entry.id == id);
    if (waiting) {
      await _store.remove(id);
      _changed();
    }
    return waiting;
  }

  /// The writes that are still waiting, oldest first.
  Future<List<OutboxEntry>> pending() => _store.loadAll();

  /// The earliest time at which [flush] has something to send, or `null`
  /// when the outbox is empty. A time that is not in the future means "now".
  Future<DateTime?> nextDue() async {
    final seenLanes = <String>{};
    DateTime? earliest;
    for (final entry in await _store.loadAll()) {
      // Only the first entry of a lane can be sent next.
      if (!seenLanes.add(entry.lane)) continue;
      final due = entry.nextAttemptAt ?? _now().toUtc();
      if (earliest == null || due.isBefore(earliest)) earliest = due;
    }
    return earliest;
  }

  /// Tries to deliver every write that is due and reports what happened.
  ///
  /// Calling this while a flush is running returns that flush instead of
  /// starting a second one, so no write is ever sent twice in parallel.
  /// Writes added during a flush are picked up by the next one, and so is
  /// a write that was replaced while it was being sent. A write that was
  /// taken back with [remove] during its request is not tried again.
  ///
  /// A write that is replaced or taken back while the flush is still busy
  /// with an earlier one is sent in its new version, or not at all.
  Future<FlushReport> flush() =>
      _running ??= _flush().whenComplete(() => _running = null);

  Future<FlushReport> _flush() async {
    final sent = <OutboxEntry>[];
    final dropped = <DroppedEntry>[];
    final waitingLanes = <String>{};

    for (final listed in await _store.loadAll()) {
      if (waitingLanes.contains(listed.lane)) continue;
      // The list was read when the flush started. While earlier requests
      // were running the app may have replaced this write or taken it
      // back, so the version to send is the one in the store now.
      final entry = await _current(listed.id);
      if (entry == null || waitingLanes.contains(entry.lane)) continue;
      final due = entry.nextAttemptAt;
      if (due != null && due.isAfter(_now())) {
        waitingLanes.add(entry.lane);
        continue;
      }

      _sendingId = entry.id;
      _replacedWhileSending = false;
      _removedWhileSending = false;
      final result = await _attempt(entry);
      _sendingId = null;
      if (_replacedWhileSending) {
        // The app replaced this write while it was on its way. The result
        // belongs to the old version; the new one has not been sent, so it
        // stays, is due at once and keeps its place in the lane.
        waitingLanes.add(entry.lane);
        continue;
      }

      if (_removedWhileSending && result is SendRetry) {
        // The app took this write back while it was on its way and the
        // attempt failed: there is nothing to try again and nothing that
        // holds back the rest of the lane.
        continue;
      }

      switch (result) {
        case SendDone():
          await _store.remove(entry.id);
          _changed();
          sent.add(entry);
        case SendDiscard(:final reason):
          await _store.remove(entry.id);
          _changed();
          dropped.add(DroppedEntry(entry, reason));
        case SendRetry(:final reason):
          final attempts = entry.attempts + 1;
          if (attempts >= maxAttempts) {
            await _store.remove(entry.id);
            _changed();
            dropped.add(
              DroppedEntry(
                entry,
                'Gave up after $attempts attempts'
                '${reason == null ? '' : ': $reason'}',
              ),
            );
          } else {
            final wait = backoff.delayFor(attempts, random: _random);
            await _store.put(
              entry.afterFailedAttempt(
                nextAttemptAt: _now().toUtc().add(wait),
                error: reason,
              ),
            );
            _changed();
            waitingLanes.add(entry.lane);
          }
      }
    }

    // Counted at the end and not along the way: the app may have added or
    // taken back writes while the requests were running.
    final waiting = (await _store.loadAll()).length;
    return FlushReport(sent: sent, dropped: dropped, waiting: waiting);
  }

  void _changed() {
    if (!_changes.isClosed) _changes.add(null);
  }

  Future<OutboxEntry?> _current(String id) async {
    for (final entry in await _store.loadAll()) {
      if (entry.id == id) return entry;
    }
    return null;
  }

  Future<SendResult> _attempt(OutboxEntry entry) async {
    try {
      return await _send(entry);
    } catch (error) {
      // A sender that throws (no connection, timeout, a bug) must not stop
      // the flush or lose the write: it is an attempt that failed.
      return SendResult.retry('$error');
    }
  }

  String _newId() {
    final time = _now().microsecondsSinceEpoch.toRadixString(36);
    final count = (_idCounter++).toRadixString(36);
    final noise = _random.nextInt(1 << 32).toRadixString(36);
    return '$time-$count-$noise';
  }
}

/// What one call to [Outbox.flush] did.
final class FlushReport {
  /// Creates a report.
  const FlushReport({
    required this.sent,
    required this.dropped,
    required this.waiting,
  });

  /// The writes the backend accepted.
  final List<OutboxEntry> sent;

  /// The writes that were removed without being delivered. Show these to
  /// the user or log them - the outbox no longer has them.
  final List<DroppedEntry> dropped;

  /// How many writes were in the outbox when the flush ended, including
  /// the ones the app added while it ran.
  final int waiting;

  /// Whether nothing is left to deliver.
  bool get isDrained => waiting == 0;

  @override
  String toString() =>
      'FlushReport(sent: ${sent.length}, dropped: ${dropped.length}, '
      'waiting: $waiting)';
}

/// A write that left the outbox without being delivered, and why.
final class DroppedEntry {
  /// Creates a dropped entry.
  const DroppedEntry(this.entry, this.reason);

  /// The write as it was before the last attempt.
  final OutboxEntry entry;

  /// Why it was dropped.
  final String reason;
}

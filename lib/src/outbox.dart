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
/// [remove] takes a write back before it was delivered, [removeLane] all
/// writes of a lane. [pending] and [pendingByLane] say what still waits,
/// and [changes] tells the app when that is no longer what it was. A
/// `coalesce` hook lets a new write join the one that waits in front of it.
///
/// The outbox does not watch the network itself. Call [flush] when it makes
/// sense for the app: at start-up, when the connection comes back, after
/// [add], and at the time [nextDue] returns.
final class Outbox {
  /// Creates an outbox on top of [store] that delivers with [send].
  ///
  /// A write is dropped after [maxAttempts] failed attempts. [now] and
  /// [random] exist so tests can control time and jitter.
  ///
  /// With [coalesce], [add] asks whether a new write can join the newest
  /// waiting write of its lane instead of becoming a request of its own,
  /// see [OutboxCoalescer]. The hook is not saved in the store: pass it
  /// again when the outbox is created after a restart.
  Outbox({
    required OutboxStore store,
    required OutboxSender send,
    OutboxCoalescer? coalesce,
    this.backoff = const Backoff(),
    this.maxAttempts = 8,
    DateTime Function() now = DateTime.now,
    math.Random? random,
  }) : _store = store,
       _send = send,
       _coalesce = coalesce,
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
  final OutboxCoalescer? _coalesce;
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

  // What [add] needs to know to coalesce safely. [_busyId] is the write the
  // flush is sending or still settling in the store; [_flushSteps] moves
  // each time the flush takes a write up or is done with one, so a list
  // that was read across such a step is known to be out of date.
  // [_removing] holds the ids [remove] is working on, [_merging] the ids a
  // merged payload is being saved for.
  String? _busyId;
  int _flushSteps = 0;
  final List<String> _removing = [];
  final Map<String, Future<void>> _merging = {};
  Future<void> _lastCoalescingAdd = Future.value();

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
  ///
  /// When the outbox has a coalesce hook and no [id] is passed, the write
  /// may be merged into the newest waiting write of its [lane]. The entry
  /// that is returned is then that write with its new payload: it has the
  /// earlier id, and [remove] with that id takes back both. See
  /// [OutboxCoalescer] for when the hook is asked.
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
    if (_coalesce != null && id == null) return _addOrMerge(entry);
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
  Future<bool> remove(String id) async => await _take(id) != null;

  /// Takes every write of [lane] out of the outbox without sending it, and
  /// returns the writes that were still waiting, oldest first.
  ///
  /// Use this when the thing the lane belongs to is gone or no longer the
  /// user's business - a record that was deleted while its edits were
  /// still unsent, a draft the user discards - and the app would otherwise
  /// have to remember the id of every write it made for it:
  ///
  /// ```dart
  /// final unsent = await outbox.removeLane('booking:42');
  /// ```
  ///
  /// Each write is taken back the way [remove] does it, and [changes] fires
  /// for each. A write of the lane that is being sent at that moment is
  /// removed and in the list, but its request cannot be called back; the
  /// [flush] that is running reports it as [remove] describes.
  ///
  /// The list is empty when the lane had no writes. A write that is added
  /// to the lane while this call runs may stay in the outbox: await the
  /// call before adding to the lane again.
  Future<List<OutboxEntry>> removeLane(String lane) async {
    final removed = <OutboxEntry>[];
    for (final listed in await _store.loadAll()) {
      if (listed.lane != lane) continue;
      // Taken one by one, so a write the flush is sending right now gets
      // the same care as in [remove]. The entry comes from the store at
      // that moment: the app may have replaced it since the list was read.
      final taken = await _take(listed.id);
      if (taken != null && taken.lane == lane) removed.add(taken);
    }
    return removed;
  }

  Future<OutboxEntry?> _take(String id) async {
    // Set before the store is called, for the same reason as in [add]: the
    // flush must not put the write back while it is being removed here.
    if (id == _sendingId) {
      _removedWhileSending = true;
      _replacedWhileSending = false;
    }
    _removing.add(id);
    try {
      OutboxEntry? waiting;
      for (final entry in await _store.loadAll()) {
        if (entry.id == id) waiting = entry;
      }
      if (waiting != null) {
        await _store.remove(id);
        _changed();
      }
      return waiting;
    } finally {
      _removing.remove(id);
    }
  }

  Future<OutboxEntry> _addOrMerge(OutboxEntry added) async {
    // One at a time: a second add must see what the first one saved, or
    // both would merge into the same old payload and one would be lost.
    final previous = _lastCoalescingAdd;
    final finished = Completer<void>();
    _lastCoalescingAdd = finished.future;
    await previous;
    try {
      OutboxEntry? waiting;
      while (true) {
        final steps = _flushSteps;
        final entries = await _store.loadAll();
        // The flush took a write up or finished one while the list was
        // read. The list may still show a write that is gone by now.
        if (steps != _flushSteps) continue;
        for (final entry in entries) {
          if (entry.lane == added.lane) waiting = entry;
        }
        break;
      }
      // No await from here until the store is called: the checks below
      // have to hold at the moment the merged write is handed over.
      final payload = waiting == null || !_canMergeInto(waiting)
          ? null
          : _coalesce!(waiting, added);
      if (waiting == null || payload == null) {
        await _store.put(added);
        _changed();
        return added;
      }

      final merged = OutboxEntry(
        id: waiting.id,
        type: waiting.type,
        payload: Map.unmodifiable(payload),
        createdAt: waiting.createdAt,
        lane: waiting.lane,
      );
      // The flush waits for this before it sends the write, so it cannot
      // send the old payload and then remove the new one.
      final saved = Completer<void>();
      _merging[merged.id] = saved.future;
      try {
        await _store.put(merged);
      } finally {
        unawaited(_merging.remove(merged.id));
        saved.complete();
      }
      _changed();
      return merged;
    } finally {
      finished.complete();
    }
  }

  // A write the backend may already have seen keeps its payload: one that
  // is on its way, one that was tried before, and one the app is taking
  // back at this moment.
  bool _canMergeInto(OutboxEntry waiting) =>
      waiting.attempts == 0 &&
      waiting.id != _busyId &&
      !_removing.contains(waiting.id);

  /// The writes that are still waiting, oldest first.
  ///
  /// With [lane], only the writes of that lane - what a screen needs to
  /// show "2 changes of this booking not saved yet" next to one record:
  ///
  /// ```dart
  /// final unsent = await outbox.pending(lane: 'booking:42');
  /// ```
  ///
  /// The list is empty when nothing waits, or nothing in that lane.
  Future<List<OutboxEntry>> pending({String? lane}) async {
    final entries = await _store.loadAll();
    if (lane == null) return entries;
    return [
      for (final entry in entries)
        if (entry.lane == lane) entry,
    ];
  }

  /// How many writes wait in each lane.
  ///
  /// For a list of records that marks the ones with unsent changes: one
  /// read of the store instead of one [pending] call per row.
  ///
  /// ```dart
  /// final unsent = await outbox.pendingByLane();
  /// final count = unsent['booking:42'] ?? 0;
  /// ```
  ///
  /// A lane without writes has no key, so the map is empty when the outbox
  /// is. The keys are in the order of each lane's oldest write. Writes that
  /// were added without a lane are counted under
  /// [OutboxEntry.defaultLane].
  Future<Map<String, int>> pendingByLane() async {
    final counts = <String, int>{};
    for (final entry in await _store.loadAll()) {
      counts[entry.lane] = (counts[entry.lane] ?? 0) + 1;
    }
    return counts;
  }

  /// The earliest time at which [flush] has something to send, or `null`
  /// when the outbox is empty. A time that is not in the future means "now".
  ///
  /// A flush that ended with [FlushReport.unreachable] changed nothing, so
  /// this still says "now" afterwards. Do not answer that with another
  /// flush at once; wait for the connection.
  ///
  /// With [lane], the time for that lane alone: when its oldest write is
  /// tried next, or `null` when the lane has no writes. Use it to show
  /// "next attempt in 30 seconds" next to one record.
  Future<DateTime?> nextDue({String? lane}) async {
    final seenLanes = <String>{};
    DateTime? earliest;
    for (final entry in await _store.loadAll()) {
      if (lane != null && entry.lane != lane) continue;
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
  ///
  /// A write that [add] merged another one into is sent once, with the
  /// merged payload.
  ///
  /// With [retryNow], writes whose waiting time after a failed attempt is
  /// not over are tried as well. Use it when the app has a reason to think
  /// a request will get through now - the connection came back, or the
  /// user tapped "try again" - and not for the regular triggers, or the
  /// backoff protects nothing. Such an attempt counts like any other: when
  /// it fails, the write waits the next, longer time, and it is dropped
  /// once `maxAttempts` attempts have failed. The order within a lane
  /// stays as it is.
  ///
  /// A waiting time the backend asked for with [SendResult.retryAfter] is
  /// skipped in the same way, so keep [retryNow] for moments when the
  /// reason for that answer is likely gone as well.
  ///
  /// A flush that is already running is returned as it was started; it
  /// does not begin to skip waiting times halfway. Await it and call again
  /// when [FlushReport.waiting] is not zero.
  ///
  /// When the sender answers [SendResult.unreachable], the flush ends with
  /// that write: it is kept as it was, the lanes behind it are not tried,
  /// and [FlushReport.unreachable] is `true`.
  Future<FlushReport> flush({bool retryNow = false}) =>
      _running ??= _flush(retryNow).whenComplete(() {
        _running = null;
        if (_busyId != null) _settled();
      });

  Future<FlushReport> _flush(bool retryNow) async {
    final sent = <OutboxEntry>[];
    final dropped = <DroppedEntry>[];
    final failed = <OutboxEntry>[];
    final waitingLanes = <String>{};
    var unreachable = false;
    String? unreachableReason;

    for (final listed in await _store.loadAll()) {
      if (waitingLanes.contains(listed.lane)) continue;
      // The list was read when the flush started. While earlier requests
      // were running the app may have replaced this write or taken it
      // back, so the version to send is the one in the store now.
      var entry = await _current(listed.id);
      // An [add] may be saving a merged payload for this write right now.
      // Wait for it, so the request carries what the store will hold.
      for (
        var saving = _merging[listed.id];
        saving != null;
        saving = _merging[listed.id]
      ) {
        await saving;
        entry = await _current(listed.id);
      }
      if (entry == null || waitingLanes.contains(entry.lane)) continue;
      final due = entry.nextAttemptAt;
      if (!retryNow && due != null && due.isAfter(_now())) {
        waitingLanes.add(entry.lane);
        continue;
      }

      _sendingId = entry.id;
      _busyId = entry.id;
      _flushSteps++;
      _replacedWhileSending = false;
      _removedWhileSending = false;
      final result = await _attempt(entry);
      _sendingId = null;
      if (result is SendUnreachable) {
        // The request did not get to the backend, so nothing about the
        // write changes: no attempt is counted and no waiting time set.
        // What the app did meanwhile stands as it is - a replaced write is
        // in the store in its new version, a removed one is gone. The
        // other lanes would run into the same wall, so the flush ends.
        _settled();
        unreachable = true;
        unreachableReason = result.reason;
        break;
      }
      if (_replacedWhileSending) {
        // The app replaced this write while it was on its way. The result
        // belongs to the old version; the new one has not been sent, so it
        // stays, is due at once and keeps its place in the lane.
        _settled();
        waitingLanes.add(entry.lane);
        continue;
      }

      if (_removedWhileSending && result is SendRetry) {
        // The app took this write back while it was on its way and the
        // attempt failed: there is nothing to try again and nothing that
        // holds back the rest of the lane.
        _settled();
        continue;
      }

      switch (result) {
        case SendUnreachable():
          // Not reached: the flush ended above.
          break;
        case SendDone():
          await _store.remove(entry.id);
          _changed();
          sent.add(entry);
        case SendDiscard(:final reason):
          await _store.remove(entry.id);
          _changed();
          dropped.add(DroppedEntry(entry, reason));
        case SendRetry(:final reason, :final after):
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
            // The backend may have named a time to stay away. It is a
            // lower limit: the backoff still applies when it is longer.
            final ownWait = backoff.delayFor(attempts, random: _random);
            final wait = after != null && after > ownWait ? after : ownWait;
            final kept = entry.afterFailedAttempt(
              nextAttemptAt: _now().toUtc().add(wait),
              error: reason,
            );
            await _store.put(kept);
            _changed();
            failed.add(kept);
            waitingLanes.add(entry.lane);
          }
      }
      _settled();
    }

    // Counted at the end and not along the way: the app may have added or
    // taken back writes while the requests were running.
    final waiting = (await _store.loadAll()).length;
    return FlushReport(
      sent: sent,
      dropped: dropped,
      failed: failed,
      waiting: waiting,
      unreachable: unreachable,
      unreachableReason: unreachableReason,
    );
  }

  // The flush is done with the write it was sending: the store has the
  // outcome, so [add] may read the list and merge again.
  void _settled() {
    _busyId = null;
    _flushSteps++;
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
    this.failed = const [],
    this.unreachable = false,
    this.unreachableReason,
  });

  /// The writes the backend accepted.
  final List<OutboxEntry> sent;

  /// The writes that were removed without being delivered. Show these to
  /// the user or log them - the outbox no longer has them.
  final List<DroppedEntry> dropped;

  /// The writes that were tried without success and stay in the outbox for
  /// another attempt.
  ///
  /// Each entry is the write as it was saved after the attempt:
  /// [OutboxEntry.lastError] says why it failed, [OutboxEntry.attempts] how
  /// often by now, and [OutboxEntry.nextAttemptAt] when it is due again.
  /// Use it to tell "the backend could not be reached" from "nothing was
  /// due":
  ///
  /// ```dart
  /// final report = await outbox.flush();
  /// if (report.failed.isNotEmpty) {
  ///   // "No connection to the server. Your changes are kept."
  /// }
  /// ```
  ///
  /// Not in this list: the writes behind a failed one in its lane (they
  /// were not tried), a write that failed for the last time (it is in
  /// [dropped]), a write the app replaced or took back while its request
  /// was on its way, and the write a flush stopped at, see [unreachable].
  ///
  /// The list says what this flush did, not what the outbox holds now: the
  /// app may have taken a write back or replaced it after its attempt.
  /// `Outbox.pending` has the current state.
  final List<OutboxEntry> failed;

  /// Whether the flush ended early because the sender answered
  /// [SendResult.unreachable]: the backend could not be reached at all.
  ///
  /// The write that got this answer is not in [failed] - it was not
  /// changed - and the lanes behind it were not tried. [sent], [dropped]
  /// and [failed] have what the flush did before it stopped.
  ///
  /// ```dart
  /// final report = await outbox.flush();
  /// if (report.unreachable) {
  ///   // "You are offline. Your changes are sent when you are back."
  ///   // Flush again when the connection returns, not on a timer.
  /// }
  /// ```
  final bool unreachable;

  /// The reason the sender gave with [SendResult.unreachable], or `null`
  /// when it gave none or the flush did not end that way.
  final String? unreachableReason;

  /// How many writes were in the outbox when the flush ended, including
  /// the ones the app added while it ran.
  final int waiting;

  /// Whether nothing is left to deliver.
  bool get isDrained => waiting == 0;

  @override
  String toString() =>
      'FlushReport(sent: ${sent.length}, dropped: ${dropped.length}, '
      'failed: ${failed.length}, waiting: $waiting'
      '${unreachable ? ', unreachable' : ''})';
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

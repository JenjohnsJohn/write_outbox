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
/// writes of a lane, [removeAll] every write - for a sign-out. A write
/// that was added with `expiresAt` is dropped instead of sent once that
/// time has come - by [flush], or by [dropExpired] while the app does not
/// flush. `flush(budget: ...)` stops
/// starting requests when the app's time for the work is up, and
/// `flush(lane: ...)` sends the writes of one lane only. A sender that
/// answers [SendResult.discardLane] has the writes behind a refused one
/// removed with it. [pending] and
/// [pendingByLane] say what still waits, and [changes] tells the app when
/// that is no longer what it was. A `coalesce` hook lets a new write join
/// the one that waits in front of it.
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
  // [_removing] holds the ids [remove] is working on, each with the lane
  // the call is limited to or `null`; [_merging] the ids a merged payload
  // is being saved for.
  String? _busyId;
  int _flushSteps = 0;
  final List<(String, String?)> _removing = [];

  // The lanes [removeLane] is emptying right now, from its call until it
  // has taken the last write; `null` stands for every lane, [removeAll].
  final List<String?> _emptying = [];
  final Map<String, Future<void>> _merging = {};

  // The ids of writes that are being removed because they are too old, by
  // the flush or by [dropExpired], so each is reported by one of them only.
  // [_handed] moves each time [add], [remove] and the calls built on it, or
  // [dropExpired] hand the store a write to save or to remove: a list that
  // was read across that may show a write the app has replaced or one that
  // is gone. What the flush does to the store moves [_flushSteps].
  final Set<String> _expiring = {};
  int _handed = 0;

  // How many saves and removals the store is still working on. A list is
  // read only when there are none, see [_listNow].
  int _storing = 0;
  Completer<void>? _stored;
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
  ///
  /// With [expiresAt], the write is only worth sending before that time: a
  /// "running 10 minutes late" for a booking is of no use to anyone once
  /// the booking has started.
  ///
  /// ```dart
  /// await outbox.add(
  ///   'booking.late',
  ///   {'id': 42, 'minutes': 10},
  ///   lane: 'booking:42',
  ///   expiresAt: booking.start,
  /// );
  /// ```
  ///
  /// From that time on [flush] removes the write without a request and
  /// lists it in [FlushReport.dropped] with [DroppedEntry.expired]. The
  /// outbox has no timer: until a flush or [dropExpired] runs, the write
  /// is still in [pending]; [OutboxEntry.isExpiredAt] tells which ones are
  /// too old. A
  /// request that started before that time is not called back. Replacing a
  /// write by its [id] replaces its [expiresAt] as well, also with none.
  Future<OutboxEntry> add(
    String type,
    Map<String, Object?> payload, {
    String lane = OutboxEntry.defaultLane,
    String? id,
    DateTime? expiresAt,
  }) async {
    final entry = OutboxEntry(
      id: id ?? _newId(),
      type: type,
      payload: Map.unmodifiable(payload),
      createdAt: _now().toUtc(),
      lane: lane,
      expiresAt: expiresAt?.toUtc(),
    );
    if (_coalesce != null && id == null) return _addOrMerge(entry);
    // Set before the store is called: the answer to the request may arrive
    // while the store is still saving, and the flush must not remove or
    // overwrite the entry that is being saved here.
    if (entry.id == _sendingId) {
      _replacedWhileSending = true;
      _removedWhileSending = false;
    }
    _handed++;
    await _put(entry);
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
  /// From this call on a [flush] that is running starts no request for the
  /// write, also while the store has not answered this call yet.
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
  /// [flush] that is running reports it as [remove] describes. It starts no
  /// request for another write of the lane while this call runs.
  ///
  /// The list is empty when the lane had no writes. A write that is added
  /// to the lane while this call runs may stay in the outbox: await the
  /// call before adding to the lane again.
  Future<List<OutboxEntry>> removeLane(String lane) => _takeAll(lane);

  /// Takes every write out of the outbox without sending it, and returns
  /// the writes that were still waiting, oldest first.
  ///
  /// Use this when the writes are no longer this user's to send: the user
  /// signs out, or deletes the account, and the next person on the device
  /// must not have them delivered under another sign-in.
  ///
  /// ```dart
  /// final unsent = await outbox.removeAll();
  /// if (unsent.isNotEmpty) {
  ///   // "3 changes were not saved and are gone."
  /// }
  /// ```
  ///
  /// The outbox does not ask: when the user should have a say, read
  /// [pending] first and call this after the answer.
  ///
  /// Each write is taken back the way [remove] does it, and [changes] fires
  /// for each. A write that is being sent at that moment is removed and in
  /// the list, but its request cannot be called back; the [flush] that is
  /// running reports it as [remove] describes and sends nothing after it.
  ///
  /// The list is empty when nothing waited. A write that is added while
  /// this call runs may stay in the outbox: await the call before the app
  /// adds again. The store is left as it is - a `FileOutboxStore` keeps its
  /// file, with no writes in it.
  Future<List<OutboxEntry>> removeAll() => _takeAll(null);

  // Every write, or every write of [lane].
  Future<List<OutboxEntry>> _takeAll(String? lane) async {
    final removed = <OutboxEntry>[];
    // From here on a flush starts no request for a write of the lane: the
    // call takes the writes one by one, and the flush must not get to the
    // later ones first.
    _emptying.add(lane);
    try {
      if (_storing > 0) await _storeDone();
      for (final listed in await _store.loadAll()) {
        if (lane != null && listed.lane != lane) continue;
        // Taken one by one, so a write the flush is sending right now gets
        // the same care as in [remove]. The entry comes from the store at
        // that moment: the app may have replaced it since the list was
        // read. A write the app has moved to another lane by its id
        // meanwhile is not this call's to take.
        final taken = await _take(listed.id, lane: lane);
        if (taken != null) removed.add(taken);
      }
    } finally {
      _emptying.remove(lane);
    }
    return removed;
  }

  /// Removes every write whose `expiresAt` has come, without a request, and
  /// returns them, oldest first.
  ///
  /// [flush] does this on its way, so an app that flushes regularly never
  /// needs it. It is for the time the app does not flush - the device is
  /// offline and the app waits for the connection - and a screen that shows
  /// what is not saved yet would otherwise keep listing writes nobody is
  /// going to send:
  ///
  /// ```dart
  /// for (final gone in await outbox.dropExpired()) {
  ///   // "Your note 'running late' was not sent in time."
  /// }
  /// ```
  ///
  /// Each write comes back the way [FlushReport.dropped] lists it, with
  /// [DroppedEntry.expired] set, so one piece of code can handle both. The
  /// writes behind it in its lane are no longer held back, and [changes]
  /// fires once for each write that was removed. The list is empty when no
  /// write was too old.
  ///
  /// A write whose request is on its way at that moment is left alone: the
  /// answer decides, and when the attempt fails the next [flush] drops it.
  /// A write is reported once - when a flush runs at the same time, each
  /// write that is too old is in that flush's report or in this list, not
  /// in both.
  ///
  /// An error of the store is passed on. The writes it did remove before
  /// are gone then, and [changes] fires once.
  Future<List<DroppedEntry>> dropExpired() async {
    while (true) {
      if (_storing > 0) await _storeDone();
      final steps = _flushSteps;
      final handed = _handed;
      final entries = await _store.loadAll();
      // The flush moved on, or a write was saved or taken back while the
      // list was read: it may show a write that is gone or has been
      // replaced by now.
      if (steps != _flushSteps || handed != _handed) continue;
      // No await from here until every removal is with the store.
      final time = _now();
      final expired = [
        for (final entry in entries)
          if (entry.isExpiredAt(time) &&
              entry.id != _busyId &&
              !_expiring.contains(entry.id) &&
              !_isRemoving(entry.id))
            entry,
      ];
      if (expired.isEmpty) return const [];
      final ids = [for (final entry in expired) entry.id];
      _expiring.addAll(ids);
      _handed++;
      try {
        await Future.wait([for (final id in ids) _remove(id)]);
      } catch (_) {
        // Some of the writes may be gone all the same.
        _changed();
        rethrow;
      } finally {
        _expiring.removeAll(ids);
      }
      final dropped = <DroppedEntry>[];
      for (final entry in expired) {
        _changed();
        dropped.add(_expiredDrop(entry));
      }
      return dropped;
    }
  }

  static DroppedEntry _expiredDrop(OutboxEntry entry) => DroppedEntry(
    entry,
    'Expired at ${entry.expiresAt!.toUtc().toIso8601String()}',
    expired: true,
  );

  // With [lane], only a write that is in that lane when the store is read.
  Future<OutboxEntry?> _take(String id, {String? lane}) async {
    // Set before the store is called, for the same reason as in [add]: the
    // flush must not put the write back while it is being removed here.
    // With [lane] the write may be in another lane by now and stay, so
    // that waits for the list.
    if (lane == null && id == _sendingId) {
      _removedWhileSending = true;
      _replacedWhileSending = false;
    }
    final call = (id, lane);
    _removing.add(call);
    try {
      OutboxEntry? waiting;
      for (final entry in await _listNow()) {
        if (entry.id == id && (lane == null || entry.lane == lane)) {
          waiting = entry;
        }
      }
      // No await from here until the store is called.
      if (waiting != null) {
        // The flush may have taken the write up after this call began.
        if (id == _sendingId) {
          _removedWhileSending = true;
          _replacedWhileSending = false;
        }
        _handed++;
        await _remove(id);
        _changed();
      }
      return waiting;
    } finally {
      _removing.remove(call);
    }
  }

  bool _isRemoving(String id) => _removing.any((call) => call.$1 == id);

  // Whether a call that is under way takes [entry] back when it gets to
  // it: [remove] with its id, or [removeLane] and [removeAll] for the lane
  // it is in.
  bool _isBeingTakenBack(OutboxEntry entry) =>
      _emptying.any((lane) => lane == null || lane == entry.lane) ||
      _removing.any(
        (call) =>
            call.$1 == entry.id && (call.$2 == null || call.$2 == entry.lane),
      );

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
        if (_storing > 0) await _storeDone();
        final steps = _flushSteps;
        final handed = _handed;
        final entries = await _store.loadAll();
        // The flush took a write up or finished one while the list was
        // read, or the app replaced a write by its id, took one back or
        // had the old ones dropped. The list may still show a write that
        // is gone by now, or one with the payload it had before.
        if (steps != _flushSteps || handed != _handed) continue;
        for (final entry in entries) {
          if (entry.lane == added.lane) waiting = entry;
        }
        break;
      }
      // No await from here until the store is called: the checks below
      // have to hold at the moment the merged write is handed over.
      final payload = waiting == null || !_canMergeInto(waiting, added)
          ? null
          : _coalesce!(waiting, added);
      if (waiting == null || payload == null) {
        _handed++;
        await _put(added);
        _changed();
        return added;
      }

      final merged = OutboxEntry(
        id: waiting.id,
        type: waiting.type,
        payload: Map.unmodifiable(payload),
        createdAt: waiting.createdAt,
        lane: waiting.lane,
        expiresAt: waiting.expiresAt,
      );
      // The flush waits for this before it sends the write, so it cannot
      // send the old payload and then remove the new one.
      final saved = Completer<void>();
      _merging[merged.id] = saved.future;
      try {
        _handed++;
        await _put(merged);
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
  // back at this moment. Two writes that are worth sending until different
  // times stay two requests, so neither is dropped or kept by the other's
  // time. Nothing joins a write that is being removed as too old.
  bool _canMergeInto(OutboxEntry waiting, OutboxEntry added) =>
      waiting.attempts == 0 &&
      waiting.id != _busyId &&
      !_isRemoving(waiting.id) &&
      !_expiring.contains(waiting.id) &&
      _sameInstant(waiting.expiresAt, added.expiresAt);

  static bool _sameInstant(DateTime? a, DateTime? b) =>
      a == null || b == null ? a == b : a.isAtSameMomentAs(b);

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
  ///
  /// A write that waits after a failed attempt and gets too old before its
  /// waiting time is over is due at its [OutboxEntry.expiresAt]: the flush
  /// at that time drops it, and the lane behind it can go on.
  Future<DateTime?> nextDue({String? lane}) async {
    final seenLanes = <String>{};
    DateTime? earliest;
    for (final entry in await _store.loadAll()) {
      if (lane != null && entry.lane != lane) continue;
      // Only the first entry of a lane can be sent next.
      if (!seenLanes.add(entry.lane)) continue;
      var due = entry.nextAttemptAt ?? _now().toUtc();
      final end = entry.expiresAt;
      if (end != null && end.isBefore(due)) due = end;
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
  ///
  /// A write whose `expiresAt` has come is removed without a request,
  /// wherever it stands in its lane and whether or not it waits after a
  /// failed attempt. It is in [FlushReport.dropped] with
  /// [DroppedEntry.expired]. A flush that ended early with
  /// [FlushReport.unreachable] has not looked at the writes behind the one
  /// it stopped at.
  ///
  /// When the sender answers [SendResult.discardLane], the write and every
  /// other write of its lane are removed, the others without a request.
  /// All of them are in [FlushReport.dropped]; the ones that stood behind
  /// have [DroppedEntry.behind]. A write that is added to the lane after
  /// the answer was handled stays and is sent by the next flush.
  ///
  /// With [budget], the flush starts no request once that much time has
  /// passed since it began. Use it where the platform gives the app a
  /// limited time to work - a background task, a push that woke the app -
  /// and being cut off in the middle would be worse than leaving the rest
  /// for the next flush:
  ///
  /// ```dart
  /// final report = await outbox.flush(budget: const Duration(seconds: 20));
  /// if (report.outOfTime) {
  ///   // Ask the platform for another run.
  /// }
  /// ```
  ///
  /// The writes that were due and not sent stay as they were - no attempt
  /// is counted - and [FlushReport.outOfTime] is `true`. Writes that are
  /// too old are still removed after the time is up, because that needs no
  /// request. A request that is on its way when the time is up is not
  /// ended: the budget limits when a request may start, not how long one
  /// takes, so give the sender a timeout of its own and leave room for it.
  /// With a budget of zero or less no request is made at all.
  ///
  /// With [lane], only the writes of that lane are looked at: the due ones
  /// are sent and the ones that are too old are removed. Use it for a
  /// "try again" next to one record, where the user asked about that
  /// record and not about everything else that waits:
  ///
  /// ```dart
  /// final report = await outbox.flush(lane: 'booking:42', retryNow: true);
  /// ```
  ///
  /// The other lanes are left exactly as they are - no request, and a
  /// write of theirs that is too old stays until a flush without [lane] or
  /// [dropExpired] runs. [FlushReport.waiting] still counts every write in
  /// the outbox, so [FlushReport.isDrained] is about the whole outbox;
  /// `pending(lane: ...)` says what is left in the lane. A lane without
  /// writes makes no request.
  ///
  /// Like [retryNow], [budget] and [lane] do not change a flush that is
  /// already running: that flush is returned, whatever it was started for.
  /// When it matters that the lane was tried, await it and call again.
  Future<FlushReport> flush({
    bool retryNow = false,
    Duration? budget,
    String? lane,
  }) => _running ??= _flush(retryNow, budget, lane).whenComplete(() {
    _running = null;
    if (_busyId != null) _settled();
  });

  Future<FlushReport> _flush(
    bool retryNow,
    Duration? budget,
    String? lane,
  ) async {
    // Read before the store is: loading the list is part of the time the
    // app has.
    final deadline = budget == null ? null : _now().add(budget);
    var outOfTime = false;
    final sent = <OutboxEntry>[];
    final dropped = <DroppedEntry>[];
    final failed = <OutboxEntry>[];
    final waitingLanes = <String>{};
    var unreachable = false;
    String? unreachableReason;

    if (_storing > 0) await _storeDone();
    for (final listed in await _store.loadAll()) {
      // A flush of one lane does not touch the others.
      if (lane != null && listed.lane != lane) continue;
      // A write that is too old is dropped even when its lane waits; the
      // others in a waiting lane are not looked at again.
      if (waitingLanes.contains(listed.lane) && !listed.isExpiredAt(_now())) {
        continue;
      }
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
      if (entry == null) continue;
      // Replaced by its id with a write of another lane since the list was
      // read: no longer this flush's business.
      if (lane != null && entry.lane != lane) continue;
      // The app is taking this write back and its call has not read the
      // list yet. The write is the app's from the moment it asked: no
      // request, and it is not reported as too old either. The call finds
      // it in the store and returns it.
      if (_isBeingTakenBack(entry)) continue;
      if (entry.isExpiredAt(_now())) {
        // [dropExpired] is removing this write and reports it.
        if (_expiring.contains(entry.id)) continue;
        // Too old to be of use: no request, and nothing to wait for.
        _expiring.add(entry.id);
        _flushSteps++;
        try {
          await _remove(entry.id);
        } finally {
          _expiring.remove(entry.id);
        }
        _changed();
        dropped.add(_expiredDrop(entry));
        continue;
      }
      if (waitingLanes.contains(entry.lane)) continue;
      final due = entry.nextAttemptAt;
      if (!retryNow && due != null && due.isAfter(_now())) {
        waitingLanes.add(entry.lane);
        continue;
      }
      if (deadline != null && !_now().isBefore(deadline)) {
        // No time for another request. The write and the ones behind it in
        // its lane stay as they are; the loop goes on only to remove what
        // is too old.
        outOfTime = true;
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
          await _remove(entry.id);
          _changed();
          sent.add(entry);
        case SendDiscard(:final reason, lane: final wholeLane):
          await _remove(entry.id);
          _changed();
          dropped.add(DroppedEntry(entry, reason));
          if (wholeLane) {
            dropped.addAll(await _dropBehind(entry, reason));
          }
        case SendRetry(:final reason, :final after):
          final attempts = entry.attempts + 1;
          if (attempts >= maxAttempts) {
            await _remove(entry.id);
            _changed();
            dropped.add(
              DroppedEntry(
                entry,
                'Gave up after $attempts attempts'
                '${reason == null ? '' : ': $reason'}',
                gaveUp: true,
                lastError: reason,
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
            await _put(kept);
            _changed();
            failed.add(kept);
            waitingLanes.add(entry.lane);
          }
      }
      _settled();
    }

    // Counted at the end and not along the way: the app may have added or
    // taken back writes while the requests were running.
    final waiting = (await _listNow()).length;
    return FlushReport(
      sent: sent,
      dropped: dropped,
      failed: failed,
      waiting: waiting,
      unreachable: unreachable,
      unreachableReason: unreachableReason,
      outOfTime: outOfTime,
    );
  }

  // The sender said the lane of [head] is of no use without it: every
  // other write of that lane goes, without a request.
  Future<List<DroppedEntry>> _dropBehind(
    OutboxEntry head,
    String reason,
  ) async {
    final dropped = <DroppedEntry>[];
    if (_storing > 0) await _storeDone();
    for (final listed in await _store.loadAll()) {
      if (listed.lane != head.lane) continue;
      // An [add] may be saving a merged payload for this write right now.
      // Wait for it, so the report has what the app handed over.
      for (
        var saving = _merging[listed.id];
        saving != null;
        saving = _merging[listed.id]
      ) {
        await saving;
      }
      // [dropExpired] is removing this write and reports it, or the app
      // is taking it back and knows.
      if (_expiring.contains(listed.id)) continue;
      if (_isRemoving(listed.id)) continue;
      // The entry comes from the store at that moment, and only when it
      // is still in the lane: the app may have replaced it by its id.
      final taken = await _take(listed.id, lane: head.lane);
      // A list [add] read across this may show the write that is gone.
      _flushSteps++;
      if (taken != null) {
        dropped.add(DroppedEntry(taken, reason, behind: head.id));
      }
    }
    return dropped;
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
    for (final entry in await _listNow()) {
      if (entry.id == id) return entry;
    }
    return null;
  }

  // The list of the store, read again for as long as the flush moved on or
  // the app had a write saved or taken back while it was read: a store may
  // answer with the list from before that, which shows a write that is
  // gone by now or one as it was before. Without an await between this
  // answer and what the caller hands the store, the caller acts on the
  // outbox as it is.
  //
  // The list is asked for only when the store is done with every save and
  // removal this outbox handed it, here and wherever else the outbox goes
  // on to act on a list. A store may show a change only once its `put` or
  // `remove` has completed - one that queues its changes and answers a
  // read from what it has so far, as `FileOutboxStore` does.
  Future<List<OutboxEntry>> _listNow() async {
    while (true) {
      if (_storing > 0) await _storeDone();
      final steps = _flushSteps;
      final handed = _handed;
      final entries = await _store.loadAll();
      if (steps == _flushSteps && handed == _handed) return entries;
    }
  }

  Future<void> _storeDone() async {
    while (_storing > 0) {
      await (_stored ??= Completer<void>()).future;
    }
  }

  Future<void> _put(OutboxEntry entry) => _handOver(_store.put(entry));

  Future<void> _remove(String id) => _handOver(_store.remove(id));

  // Every save and removal goes to the store through here: until the store
  // is done with it, no new list is asked for. An error of the store is
  // passed on to the caller.
  Future<void> _handOver(Future<void> change) {
    _storing++;
    return change.whenComplete(() {
      if (--_storing > 0) return;
      _stored?.complete();
      _stored = null;
    });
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
    // Written out, not `1 << 32`: compiled to JavaScript a shift is done on
    // 32 bits and gives 0, which `nextInt` refuses.
    final noise = _random.nextInt(0x100000000).toRadixString(36);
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
    this.outOfTime = false,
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

  /// Whether the flush left at least one write unsent that was due, because
  /// the `budget` it was started with was used up.
  ///
  /// Such a write is not in [failed] - it was not tried and not changed -
  /// and `Outbox.nextDue` still says it is due. [sent], [dropped] and
  /// [failed] have what the flush did in its time. Always `false` for a
  /// flush without a budget, and for one that ended with [unreachable]
  /// before its time was up.
  ///
  /// `false` does not mean the outbox is empty: writes that wait after a
  /// failed attempt are not due. [isDrained] answers that.
  final bool outOfTime;

  /// How many writes were in the outbox when the flush ended, including
  /// the ones the app added while it ran.
  final int waiting;

  /// Whether nothing is left to deliver.
  bool get isDrained => waiting == 0;

  @override
  String toString() {
    final expired = dropped.where((entry) => entry.expired).length;
    return 'FlushReport(sent: ${sent.length}, dropped: ${dropped.length}'
        '${expired == 0 ? '' : ' ($expired expired)'}, '
        'failed: ${failed.length}, waiting: $waiting'
        '${unreachable ? ', unreachable' : ''}'
        '${outOfTime ? ', out of time' : ''})';
  }
}

/// A write that left the outbox without being delivered, and why.
final class DroppedEntry {
  /// Creates a dropped entry.
  const DroppedEntry(
    this.entry,
    this.reason, {
    this.expired = false,
    this.behind,
    this.gaveUp = false,
    this.lastError,
  });

  /// The write as it was before the last attempt.
  final OutboxEntry entry;

  /// Why it was dropped.
  ///
  /// For a write the sender refused, the reason the sender gave. For one
  /// that was given up, a sentence of the outbox with the number of
  /// attempts and the sender's last reason in it; [gaveUp] and [lastError]
  /// have the same without the sentence.
  final String reason;

  /// Whether the write was dropped because its [OutboxEntry.expiresAt] had
  /// come. No request was made for it in that flush or by
  /// `Outbox.dropExpired`.
  final bool expired;

  /// The id of the write this one stood behind in its lane, when the
  /// sender answered that write with [SendResult.discardLane]; `null` for
  /// every other dropped write, also for the one that got the answer.
  ///
  /// No request was made for this write in that flush. [reason] is the
  /// reason the sender gave for the write in front.
  final String? behind;

  /// Whether the write was dropped because its last attempt failed: the
  /// sender answered [SendResult.retry] or threw, and that was attempt
  /// number `Outbox.maxAttempts`.
  ///
  /// The backend did not refuse such a write - it could not be delivered
  /// in the attempts it had. That is a different message to the user than
  /// a [SendResult.discard], and the app may want to offer it again:
  ///
  /// ```dart
  /// for (final dropped in report.dropped) {
  ///   if (dropped.gaveUp) {
  ///     // "Could not be saved after several tries." - with a "try again"
  ///     // that adds dropped.entry.payload as a new write.
  ///   }
  /// }
  /// ```
  ///
  /// `false` for a write the sender answered with [SendResult.discard] or
  /// [SendResult.discardLane], also when that answer came on the last
  /// attempt, and for a write with [expired] or [behind].
  final bool gaveUp;

  /// What the sender gave as the reason for the last failed attempt of a
  /// write with [gaveUp], as it was passed to [SendResult.retry] or the
  /// text of what the sender threw. `null` when the sender gave none, and
  /// for every write that was not given up.
  ///
  /// [entry] is the write as it was before that attempt, so its
  /// [OutboxEntry.lastError] is the reason of the attempt before.
  final String? lastError;
}

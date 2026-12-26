import 'outbox_entry.dart';

/// Sends one entry to the backend and says how it went.
///
/// An exception thrown by a sender counts as [SendResult.retry]: the outbox
/// cannot tell a missing connection from a bug. A sender that can, returns
/// [SendResult.unreachable] for the first.
typedef OutboxSender = Future<SendResult> Function(OutboxEntry entry);

/// What happened to one attempt, and therefore what the outbox does next.
sealed class SendResult {
  const SendResult();

  /// The backend has the write (or already had it). The entry is removed.
  const factory SendResult.done() = SendDone;

  /// The attempt failed for a reason that can pass, such as no connection,
  /// a timeout or a 5xx response. The entry stays and is tried again later.
  const factory SendResult.retry([String? reason]) = SendRetry;

  /// The attempt failed and the backend said how long to stay away, for
  /// example with a `Retry-After` header on a 429 or a 503 response. The
  /// entry stays and is not tried again before [wait] is over.
  ///
  /// ```dart
  /// if (response.statusCode == 429) {
  ///   final seconds = int.tryParse(response.headers['retry-after'] ?? '');
  ///   if (seconds != null) {
  ///     return SendResult.retryAfter(Duration(seconds: seconds), 'HTTP 429');
  ///   }
  /// }
  /// ```
  ///
  /// [wait] is a lower limit, not the waiting time itself: the write waits
  /// the time the outbox's backoff gives or [wait], whichever is longer.
  /// A [wait] of zero or less is the same as [SendResult.retry].
  ///
  /// `Backoff.max` does not shorten [wait]. Limit it in the sender when the
  /// app should not wait as long as a backend may ask for.
  ///
  /// The attempt counts like any other failed one, also towards the
  /// attempts after which a write is dropped. `Outbox.flush` with
  /// `retryNow` skips this waiting time as it skips the others.
  const factory SendResult.retryAfter(Duration wait, [String? reason]) =
      SendRetry.after;

  /// The request did not get as far as the backend: the device has no
  /// connection, the host name could not be resolved, the connection was
  /// refused. The entry stays exactly as it was, and the flush stops.
  ///
  /// ```dart
  /// try {
  ///   response = await api.post('/${entry.type}', body: entry.payload);
  /// } on SocketException catch (error) {
  ///   return SendResult.unreachable(error.message);
  /// }
  /// ```
  ///
  /// Different from [SendResult.retry] in three ways:
  ///
  /// - The attempt is not counted. A phone that is offline for a day does
  ///   not use up the attempts after which a write is dropped.
  /// - No waiting time is set. The write is due as before, so the first
  ///   flush after the connection is back sends it.
  /// - The flush ends there. The writes of the other lanes would fail the
  ///   same way and are not tried; `FlushReport.unreachable` is `true`.
  ///
  /// Use it only when the backend cannot have received the request. After
  /// a timeout nobody knows that, so a timeout is a [SendResult.retry].
  ///
  /// Nothing about the write changes, so `Outbox.nextDue` still says it is
  /// due. Do not flush again right away: wait until the app has a reason
  /// to think the backend can be reached.
  const factory SendResult.unreachable([String? reason]) = SendUnreachable;

  /// The backend will never accept this write, for example a validation
  /// error or a conflict the app resolves by letting the server win. The
  /// entry is removed and reported as dropped.
  const factory SendResult.discard(String reason) = SendDiscard;

  /// The backend will never accept this write, and the writes behind it in
  /// its lane are of no use without it: a booking that was refused, with
  /// the notes the user added to it afterwards. The entry and every other
  /// write of its lane are removed and reported as dropped.
  ///
  /// ```dart
  /// if (entry.type == 'booking.create' && response.statusCode == 422) {
  ///   return SendResult.discardLane('The booking was refused');
  /// }
  /// ```
  ///
  /// With [SendResult.discard] the writes behind the refused one are sent
  /// next, one request each, to a record the backend does not have. Here
  /// they get no request. Each is in `FlushReport.dropped` with the same
  /// [reason], and its `DroppedEntry.behind` has the id of this entry.
  ///
  /// The writes of the lane are taken as they are in the store when the
  /// answer is handled, so one that was added while the request was on its
  /// way goes as well. A write that is added to the lane after that is a
  /// new write and is sent.
  const factory SendResult.discardLane(String reason) = SendDiscard.lane;
}

/// See [SendResult.done].
final class SendDone extends SendResult {
  /// Creates the result.
  const SendDone();
}

/// See [SendResult.retry] and [SendResult.retryAfter].
final class SendRetry extends SendResult {
  /// Creates the result.
  const SendRetry([this.reason]) : after = null;

  /// Creates the result of [SendResult.retryAfter].
  const SendRetry.after(Duration this.after, [this.reason]);

  /// Why the attempt failed, if known.
  final String? reason;

  /// The time the backend asked the app to stay away, or `null` when it
  /// named none. See [SendResult.retryAfter].
  final Duration? after;
}

/// See [SendResult.unreachable].
final class SendUnreachable extends SendResult {
  /// Creates the result.
  const SendUnreachable([this.reason]);

  /// Why the backend could not be reached, if known.
  final String? reason;
}

/// See [SendResult.discard] and [SendResult.discardLane].
final class SendDiscard extends SendResult {
  /// Creates the result.
  const SendDiscard(this.reason) : lane = false;

  /// Creates the result of [SendResult.discardLane].
  const SendDiscard.lane(this.reason) : lane = true;

  /// Why the write can never succeed.
  final String reason;

  /// Whether the other writes of the entry's lane are removed with it. See
  /// [SendResult.discardLane].
  final bool lane;
}

/// Decides whether a write that is being added joins one that still waits.
///
/// `Outbox.add` calls this with the newest waiting write of the same lane
/// as [waiting] and the new write as [added]. Return the payload the
/// waiting write should carry from now on, or `null` to keep both.
///
/// ```dart
/// Map<String, Object?>? coalesce(OutboxEntry waiting, OutboxEntry added) {
///   if (waiting.type != 'profile.update') return null;
///   if (added.type != 'profile.update') return null;
///   return {...waiting.payload, ...added.payload};
/// }
/// ```
///
/// When a payload is returned, the waiting write keeps its id, type, lane,
/// creation time and place in the order, and [added] is not saved as a
/// write of its own. Returning the payload of [added] replaces the waiting
/// write; returning a combination merges the two.
///
/// The hook is only asked about a write that can still change safely:
///
/// - It is the newest write in the lane. Merging into an older one would
///   move the new write in front of the writes between them.
/// - It has never been tried and is not being sent. The backend may
///   already have a write that was tried, under the same id, and would
///   treat the merged one as a repeat.
/// - It is not being taken back with `Outbox.remove` at that moment.
/// - `Outbox.add` was called without an `id`. A write with an id of its
///   own replaces the write with that id and nothing else.
///
/// In every other case the new write is added behind the waiting one, as
/// it would be without a hook.
///
/// The hook runs inside `Outbox.add`, must not be asynchronous and should
/// not call the outbox. When it throws, `add` throws the same error and
/// nothing is saved.
typedef OutboxCoalescer =
    Map<String, Object?>? Function(OutboxEntry waiting, OutboxEntry added);

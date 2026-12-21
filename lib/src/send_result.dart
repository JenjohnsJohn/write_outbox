import 'outbox_entry.dart';

/// Sends one entry to the backend and says how it went.
///
/// An exception thrown by a sender counts as [SendResult.retry].
typedef OutboxSender = Future<SendResult> Function(OutboxEntry entry);

/// What happened to one attempt, and therefore what the outbox does next.
sealed class SendResult {
  const SendResult();

  /// The backend has the write (or already had it). The entry is removed.
  const factory SendResult.done() = SendDone;

  /// The attempt failed for a reason that can pass, such as no connection,
  /// a timeout or a 5xx response. The entry stays and is tried again later.
  const factory SendResult.retry([String? reason]) = SendRetry;

  /// The backend will never accept this write, for example a validation
  /// error or a conflict the app resolves by letting the server win. The
  /// entry is removed and reported as dropped.
  const factory SendResult.discard(String reason) = SendDiscard;
}

/// See [SendResult.done].
final class SendDone extends SendResult {
  /// Creates the result.
  const SendDone();
}

/// See [SendResult.retry].
final class SendRetry extends SendResult {
  /// Creates the result.
  const SendRetry([this.reason]);

  /// Why the attempt failed, if known.
  final String? reason;
}

/// See [SendResult.discard].
final class SendDiscard extends SendResult {
  /// Creates the result.
  const SendDiscard(this.reason);

  /// Why the write can never succeed.
  final String reason;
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

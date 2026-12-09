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

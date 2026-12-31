import 'mutation_entry.dart';

/// Outcome returned by a [MutationExecutor] for a single mutation attempt.
sealed class MutationResult {
  const MutationResult();

  /// The mutation succeeded remotely.
  const factory MutationResult.success({Map<String, dynamic>? serverPayload}) =
      MutationSuccess;

  /// The mutation failed transiently and should be retried with backoff.
  const factory MutationResult.retryableFailure(
    Object error, {
    Duration? retryAfter,
  }) = MutationRetryableFailure;

  /// The mutation failed permanently and must move to `deadLetter`.
  const factory MutationResult.permanentFailure(Object error) =
      MutationPermanentFailure;

  /// The mutation conflicted with remote state and requires resolution.
  const factory MutationResult.conflict(
    Object error, {
    Map<String, dynamic>? serverPayload,
  }) = MutationConflict;
}

/// Successful mutation execution result.
final class MutationSuccess extends MutationResult {
  /// Creates a [MutationSuccess].
  const MutationSuccess({this.serverPayload});

  /// Optional response payload returned by the server.
  final Map<String, dynamic>? serverPayload;
}

/// Transient failure result eligible for exponential backoff retry.
final class MutationRetryableFailure extends MutationResult {
  /// Creates a [MutationRetryableFailure].
  const MutationRetryableFailure(this.error, {this.retryAfter});

  /// Cause of the transient failure.
  final Object error;

  /// Optional server-provided delay overriding the configured retry policy.
  final Duration? retryAfter;
}

/// Non-retryable failure result that immediately dead-letters the entry.
final class MutationPermanentFailure extends MutationResult {
  /// Creates a [MutationPermanentFailure].
  const MutationPermanentFailure(this.error);

  /// Cause of the permanent failure.
  final Object error;
}

/// Conflict result passed to the queue's conflict resolver.
final class MutationConflict extends MutationResult {
  /// Creates a [MutationConflict].
  const MutationConflict(this.error, {this.serverPayload});

  /// Error describing the conflict (for example an HTTP 409 response).
  final Object error;

  /// Optional authoritative server payload associated with the conflict.
  final Map<String, dynamic>? serverPayload;
}

/// Executes a single [MutationEntry] against a remote backend or service.
typedef MutationExecutor = Future<MutationResult> Function(MutationEntry entry);

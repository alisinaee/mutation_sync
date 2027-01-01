import 'enums.dart';
import 'mutation_entry.dart';
import 'mutation_queue.dart';

/// Base class for all events emitted on `MutationQueue.events`.
sealed class MutationEvent {
  const MutationEvent({required this.timestamp});

  /// UTC timestamp when the event was emitted.
  final DateTime timestamp;
}

/// Emitted when a new entry is saved, or when `enqueue` found an existing one.
final class MutationEnqueuedEvent extends MutationEvent {
  /// Creates a [MutationEnqueuedEvent].
  const MutationEnqueuedEvent({
    required this.entry,
    required this.deduplicated,
    required super.timestamp,
  });

  /// The enqueued or matching existing entry.
  final MutationEntry entry;

  /// `true` when an existing entry matched the provided `idempotencyKey`.
  final bool deduplicated;
}

/// Emitted after the optional `onOptimisticApply` callback completes.
final class MutationOptimisticAppliedEvent extends MutationEvent {
  /// Creates a [MutationOptimisticAppliedEvent].
  const MutationOptimisticAppliedEvent({
    required this.entry,
    required super.timestamp,
  });

  /// The entry whose optimistic change was applied locally.
  final MutationEntry entry;
}

/// Emitted immediately before the executor is invoked for [entry].
final class MutationStartedEvent extends MutationEvent {
  /// Creates a [MutationStartedEvent].
  const MutationStartedEvent({
    required this.entry,
    required super.timestamp,
  });

  /// Entry transitioning into `inFlight`.
  final MutationEntry entry;
}

/// Emitted when an entry finishes successfully or resolves via `serverWins`.
final class MutationCompletedEvent extends MutationEvent {
  /// Creates a [MutationCompletedEvent].
  const MutationCompletedEvent({
    required this.entry,
    this.serverPayload,
    required super.timestamp,
  });

  /// The completed entry.
  final MutationEntry entry;

  /// Optional payload returned by the server.
  final Map<String, dynamic>? serverPayload;
}

/// Emitted when an entry fails with a retryable error and is scheduled again.
final class MutationFailedEvent extends MutationEvent {
  /// Creates a [MutationFailedEvent].
  const MutationFailedEvent({
    required this.entry,
    required this.error,
    required this.nextAttemptAt,
    required this.willRetry,
    required super.timestamp,
  });

  /// Entry after updating status and error details.
  final MutationEntry entry;

  /// Error object returned or thrown by the executor.
  final Object error;

  /// Scheduled UTC timestamp for the next attempt, if retrying.
  final DateTime? nextAttemptAt;

  /// Always `true`: a later [MutationQueue.flush] sends it again.
  final bool willRetry;
}

/// Emitted when an entry moves to `deadLetter`.
final class MutationDeadLetterEvent extends MutationEvent {
  /// Creates a [MutationDeadLetterEvent].
  const MutationDeadLetterEvent({
    required this.entry,
    required this.error,
    required super.timestamp,
  });

  /// Entry in `deadLetter` state.
  final MutationEntry entry;

  /// Error that caused dead-lettering.
  final Object error;
}

/// Emitted when an executor reports a conflict and a strategy is selected.
final class MutationConflictEvent extends MutationEvent {
  /// Creates a [MutationConflictEvent].
  const MutationConflictEvent({
    required this.entry,
    required this.error,
    required this.strategy,
    this.serverPayload,
    required super.timestamp,
  });

  /// Conflicting entry.
  final MutationEntry entry;

  /// Conflict error returned by the executor.
  final Object error;

  /// Chosen resolution strategy.
  final ConflictStrategy strategy;

  /// Optional server snapshot supplied with the conflict.
  final Map<String, dynamic>? serverPayload;
}

/// Emitted after the optional `onRollback` callback completes.
final class MutationRolledBackEvent extends MutationEvent {
  /// Creates a [MutationRolledBackEvent].
  const MutationRolledBackEvent({
    required this.entry,
    required this.reason,
    required super.timestamp,
  });

  /// Entry whose optimistic change was rolled back.
  final MutationEntry entry;

  /// Error or conflict reason triggering the rollback.
  final Object reason;
}

/// Emitted when `retryFailed` re-queues a failed or dead-lettered entry.
final class MutationRetriedEvent extends MutationEvent {
  /// Creates a [MutationRetriedEvent].
  const MutationRetriedEvent({
    required this.entry,
    required super.timestamp,
  });

  /// Entry reset back to `pending`.
  final MutationEntry entry;
}

/// Emitted when a single entry is deleted via `remove`.
final class MutationRemovedEvent extends MutationEvent {
  /// Creates a [MutationRemovedEvent].
  const MutationRemovedEvent({
    required this.entry,
    required super.timestamp,
  });

  /// Removed entry.
  final MutationEntry entry;
}

/// Emitted when `clear` removes all entries from the queue and storage.
final class MutationClearedEvent extends MutationEvent {
  /// Creates a [MutationClearedEvent].
  const MutationClearedEvent({
    required this.clearedCount,
    required super.timestamp,
  });

  /// Number of entries removed by the clear operation.
  final int clearedCount;
}

/// Emitted when `onOptimisticApply`, `onRollback` or `onConflict` throws. The
/// queue goes on; a failed `onConflict` counts as `manual`.
final class MutationCallbackErrorEvent extends MutationEvent {
  /// Creates a [MutationCallbackErrorEvent].
  const MutationCallbackErrorEvent({
    required this.entry,
    required this.error,
    required this.stackTrace,
    required super.timestamp,
  });

  /// Entry the callback was called for.
  final MutationEntry entry;

  /// What the callback threw.
  final Object error;

  /// Where it was thrown.
  final StackTrace stackTrace;
}

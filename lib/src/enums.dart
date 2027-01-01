/// Lifecycle status of a [MutationEntry] inside the queue.
enum MutationStatus {
  /// Waiting to be dispatched on the next flush cycle.
  pending,

  /// Currently being executed by the configured executor.
  inFlight,

  /// Successfully processed by the remote server.
  completed,

  /// Failed with a retryable error and scheduled for a future attempt.
  failed,

  /// Permanently failed or exhausted its maximum retry attempts.
  deadLetter,
}

/// Execution priority assigned to a queued mutation.
///
/// Higher-priority entries are dispatched before lower-priority entries while
/// keeping the order of adding within one level. Priority never changes the order
/// of entries that share an `orderingKey`.
enum MutationPriority {
  /// Background or deferrable work.
  low,

  /// Standard priority for most user actions.
  normal,

  /// Important mutations that should jump ahead of standard traffic.
  high,

  /// Highest urgency, dispatched ahead of all other queued mutations.
  critical,
}

/// Strategy returned when resolving a synchronization conflict.
enum ConflictStrategy {
  /// Keep the local mutation and immediately retry it (up to `maxAttempts`).
  clientWins,

  /// Accept the remote state, roll back local optimistic changes, and complete.
  serverWins,

  /// Schedule a backoff retry for the mutation (up to `maxAttempts`).
  retry,

  /// Move the mutation to `deadLetter` for manual review without rolling back.
  manual,
}

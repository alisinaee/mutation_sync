/// Durable pure-Dart offline mutation queue for resilient local-first syncing.
///
/// Provides priority FIFO ordering, idempotency-key deduplication, exponential
/// backoff retry with optional deterministic jitter, dead-letter handling,
/// conflict resolution, optimistic apply and rollback callbacks, pluggable
/// persistence, and a typed broadcast event stream.
library;

export 'src/conflict.dart';
export 'src/enums.dart';
export 'src/mutation_entry.dart';
export 'src/mutation_event.dart';
export 'src/mutation_queue.dart';
export 'src/mutation_result.dart';
export 'src/mutation_storage.dart';
export 'src/retry_policy.dart';

/// A stored queue of writes for apps that work offline.
///
/// Add writes with `MutationQueue.enqueue` and send them with
/// `MutationQueue.flush`. The queue keeps their order, retries with backoff,
/// keeps dead letters, resolves conflicts, calls your optimistic apply and
/// rollback code, and saves itself through your `MutationStorage`.
library;

export 'src/conflict.dart';
export 'src/enums.dart';
export 'src/mutation_entry.dart';
export 'src/mutation_event.dart';
export 'src/mutation_queue.dart';
export 'src/mutation_result.dart';
export 'src/mutation_storage.dart';
export 'src/retry_policy.dart';

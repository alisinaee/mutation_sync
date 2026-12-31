## 0.1.0

- Initial pure-Dart, WASM-ready release of `offline_mutation_queue`.
- Added `MutationQueue` with durable priority + FIFO ordering, idempotency-key deduplication, single-flight flushing, and restart reload via `MutationStorage`.
- Added `MutationEntry`, `MutationStatus`, and `MutationPriority` with JSON serialization (`toJson` / `fromJson`).
- Added `RetryPolicy` with exponential backoff, max delay cap, and deterministic seeded jitter.
- Added `ConflictStrategy`, `ConflictContext`, and `ConflictResolver` for handling sync conflicts (`clientWins`, `serverWins`, `retry`, `manual`).
- Added `MutationResult` (`success`, `retryableFailure`, `permanentFailure`, `conflict`) and broadcast `MutationEvent` stream.
- Added optimistic apply and rollback hooks (`onOptimisticApply`, `onRollback`).
- Added `InMemoryMutationStorage` plus `encodeEntries` and `decodeEntries` helpers.

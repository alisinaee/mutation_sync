# Changelog

## 0.1.0

First release.

- `MutationQueue` stores writes and sends them by priority, then in the order added.
- `orderingKey` keeps the writes of one item in order, also across retries and dead letters.
- `idempotencyKey` stops the same write from being queued twice while it is in the queue.
- Retries with exponential backoff (`RetryPolicy`), dead letters and `retryFailed`.
- `pause` and `resume` for the time without a connection.
- `onOptimisticApply` and `onRollback`, and four conflict strategies.
- Your own persistence through `MutationStorage`, with `encodeEntries` and `decodeEntries`.
- Typed events on `MutationQueue.events`.
- Pure Dart, with no runtime dependencies.

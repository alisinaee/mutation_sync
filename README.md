# offline_mutation_queue

Durable pure-Dart offline mutation queue for local-first apps and resilient API syncing. Zero Flutter dependencies and fully WebAssembly (WASM) compatible across Android, iOS, Linux, macOS, Web, and Windows.

## Features

- **Priority + FIFO ordering** (`critical`, `high`, `normal`, `low`) with stable insertion ordering for equal timestamps.
- **Idempotency-key deduplication** so retries and double-taps never enqueue duplicate writes.
- **Exponential backoff retry** with configurable max delay cap and optional deterministic seeded jitter (`RetryPolicy`).
- **Dead-letter handling** after `maxAttempts` or permanent failure, with `retryFailed()` support.
- **Optimistic apply & rollback** callbacks to update local state immediately and roll back cleanly on permanent failure, exhausted retries, or `serverWins` conflict resolution.
- **Conflict resolution** with `clientWins`, `serverWins`, `retry`, and `manual` strategies via `ConflictResolver`.
- **Pluggable persistence** through `MutationStorage` (`InMemoryMutationStorage` included plus `encodeEntries` / `decodeEntries` JSON helpers).
- **Crash recovery**: entries left `inFlight` during a restart automatically reset to `pending` on reload.
- **Broadcast event stream** (`events`) emitting typed `MutationEvent` updates for logging, UI indicators, and telemetry.

## Installation

```yaml
dependencies:
  offline_mutation_queue: ^0.1.0
```

## Quick Start

```dart
import 'package:offline_mutation_queue/offline_mutation_queue.dart';

Future<void> main() async {
  final storage = InMemoryMutationStorage();
  final localTodos = <String, Map<String, dynamic>>{};

  final queue = MutationQueue(
    storage: storage,
    retryPolicy: const RetryPolicy(
      baseDelay: Duration(seconds: 1),
      maxDelay: Duration(seconds: 30),
      jitterRatio: 0.2,
      jitterSeed: 42,
    ),
    onOptimisticApply: (entry) {
      if (entry.type == 'todo.create') {
        localTodos[entry.payload['id'] as String] = entry.payload;
      }
    },
    onRollback: (entry, reason) {
      if (entry.type == 'todo.create') {
        localTodos.remove(entry.payload['id'] as String);
      }
    },
    executor: (entry) async {
      // Perform your HTTP/RPC call using entry.idempotencyKey.
      return MutationResult.success(serverPayload: entry.payload);
    },
  );

  await queue.initialize();

  await queue.enqueue(
    type: 'todo.create',
    payload: {'id': 't-1', 'title': 'Buy coffee'},
    idempotencyKey: 'create-t-1',
    priority: MutationPriority.high,
  );

  await queue.flush();
  await queue.dispose();
}
```

## Custom Persistence

Implement `MutationStorage` to persist serialized entries anywhere (SQLite, Hive, SharedPreferences, IndexedDB, or a file):

```dart
class FileBackedStorage implements MutationStorage {
  @override
  Future<List<MutationEntry>> load() async {
    final raw = await readStringFromDisk();
    return raw == null ? const [] : decodeEntries(raw);
  }

  @override
  Future<void> save(List<MutationEntry> entries) async {
    await writeStringToDisk(encodeEntries(entries));
  }

  @override
  Future<void> clear() async {
    await deleteFromDisk();
  }
}
```

## Conflict Resolution

Return `MutationResult.conflict(error, serverPayload: ...)` from your executor and provide a `ConflictResolver` to choose between:

- `ConflictStrategy.clientWins` — re-queues and immediately retries the client mutation (up to `maxAttempts`).
- `ConflictStrategy.serverWins` — triggers `onRollback` and marks the mutation resolved.
- `ConflictStrategy.retry` — schedules a backoff retry up to `maxAttempts`.
- `ConflictStrategy.manual` — moves the mutation to `deadLetter` for manual inspection without rolling back optimistic state.

## License

MIT © 2026 Ali Sinaee. See [LICENSE](LICENSE).

<h1 align="center">mutation_sync</h1>

<p align="center">
  <b>Keep your user's writes while offline, and send them in order.</b><br>
  A stored queue of writes for Dart and Flutter, with retries, dead letters, conflict handling and rollback.
</p>

<p align="center">
  <a href="https://pub.dev/packages/mutation_sync"><img src="https://img.shields.io/pub/v/mutation_sync?label=pub&color=EA580C" alt="pub version"></a>
  <a href="https://pub.dev/packages/mutation_sync/score"><img src="https://img.shields.io/pub/points/mutation_sync" alt="pub points"></a>
  <a href="https://pub.dev/packages/mutation_sync/score"><img src="https://img.shields.io/pub/likes/mutation_sync" alt="pub likes"></a>
  <a href="https://github.com/alisinaee/mutation_sync/actions/workflows/ci.yml"><img src="https://github.com/alisinaee/mutation_sync/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/platforms-android%20%7C%20ios%20%7C%20web%20%7C%20macos%20%7C%20windows%20%7C%20linux-blue" alt="platforms">
  <a href="https://github.com/alisinaee/mutation_sync/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-green" alt="MIT license"></a>
  <a href="https://alisinaee.github.io/packages/"><img src="https://img.shields.io/badge/more%20packages-Ali%20Sinaee-EA580C?logo=dart&logoColor=white" alt="More Flutter & Dart packages by Ali Sinaee"></a>
</p>

<p align="center">
  <img src="https://raw.githubusercontent.com/alisinaee/mutation_sync/main/doc/assets/lifecycle.svg" alt="The states of a queued write: pending, inFlight, completed, failed with backoff, and deadLetter" width="880">
</p>

<p align="center">
  <b><a href="https://github.com/alisinaee/mutation_sync/blob/main/example/example.md">Copy a recipe</a></b>
  &nbsp;&middot;&nbsp;
  <b><a href="https://github.com/alisinaee/mutation_sync/blob/main/doc/how-it-works.md">How it works</a></b>
  &nbsp;&middot;&nbsp;
  <b><a href="https://alisinaee.github.io/packages/">More Flutter packages</a></b>
</p>

## Why

A user saves something with no connection. A plain request fails, and the change is lost unless you store it and send it later, once and in the right order.

| | A plain request | With this package |
| --- | --- | --- |
| No connection | The write is lost | It is stored and sent later |
| The app is closed | The write is lost | It is still there after a restart |
| Create, then update, and the create fails | The update is sent first | The update waits for the create |
| The server says no | You write the undo yourself, in each place | `onRollback` runs |

## Contents

- [Quick start](#quick-start)
- [What you must know](#what-you-must-know)
- [Idempotency keys](#idempotency-keys)
- [Recipes](#recipes)
- [Options](#options)
- [Troubleshooting](#troubleshooting)
- [What is tested](#what-is-tested)

## Quick start

```bash
dart pub add mutation_sync   # or: flutter pub add mutation_sync
```

```dart
import 'package:mutation_sync/mutation_sync.dart';

Future<void> main() async {
  final queue = MutationQueue(
    storage: InMemoryMutationStorage(), // Use a real one: see the recipes.
    executor: (entry) async {
      // Your HTTP call. Send entry.idempotencyKey ?? entry.id with it.
      return const MutationResult.success();
    },
  );

  await queue.enqueue(type: 'todo.create', payload: {'id': 't1', 'title': 'Buy coffee'});
  await queue.flush();
  await queue.dispose();
}
```

Your executor answers with one of four results:

| Result | What the queue does |
| --- | --- |
| `MutationResult.success()` | Removes the entry |
| `MutationResult.retryableFailure(error)` | Waits, then sends it again on a later `flush` |
| `MutationResult.permanentFailure(error)` | Makes it a dead letter and calls `onRollback` |
| `MutationResult.conflict(error)` | Asks `onConflict` what to do |

An executor that throws counts as a retryable failure.

## What you must know

- **Nothing is sent until you call `flush`.** The queue has no timers and does not watch the network.
- **Your server has to honour an idempotency key.** An entry that was running when the app died is sent again, even if the server already got it. The same happens if saving fails after a success.
- **Each attempt counts.** After 5 failed attempts (`defaultMaxAttempts`) an entry is a dead letter. Use `pause` while offline so attempts are not used up.
- **Give related writes one `orderingKey`.** Without it, a later write goes ahead while an earlier one waits for a retry.
- **Give requests a timeout.** One entry runs at a time, so a request that never ends stops the queue.
- **One queue for one storage.** Two queues on the same storage overwrite each other.
- The whole list is saved on each change. This suits a queue of some hundreds of entries, not a database.
- The payload and `error.toString()` are stored as they are. Keep secrets out of them.

## Idempotency keys

`enqueue(idempotencyKey: ...)` stops the same write from being queued twice. What happens depends on the first one:

| The first entry with this key | A new `enqueue` with the same key |
| --- | --- |
| Is pending, running or waiting for a retry | Returns the first entry. The new type and payload are ignored |
| Succeeded (or ended with `serverWins`) | Queues a **new** entry, which is sent again |
| Succeeded, with `retainCompleted: true` | Returns the completed entry. Nothing is sent |
| Is a dead letter | Returns the dead letter. Nothing is sent until `retryFailed()`, or `remove(id)` and `enqueue` again |
| Was removed or cleared | Queues a new entry |

So the key protects against double taps while a write waits. It is not a memory of everything ever sent: that is the server's job.

## Recipes

Full code for each is in [example.md](https://github.com/alisinaee/mutation_sync/blob/main/example/example.md).

### Optimistic update with rollback

```dart
MutationQueue(
  storage: storage,
  executor: send,
  onOptimisticApply: (entry) => todos[entry.payload['id'] as String] = entry.payload,
  onRollback: (entry, reason) => todos.remove(entry.payload['id'] as String),
);
```

`enqueue` stores the write, then applies it. Rollback runs on a dead letter (except a `manual` conflict) and on `serverWins`.

### Ordered writes for one item

```dart
await queue.enqueue(type: 'todo.create', payload: todo, orderingKey: 'todo:t1');
await queue.enqueue(type: 'todo.update', payload: change, orderingKey: 'todo:t1');
```

The update is sent only after the create has completed. A dead create holds the update too, because the update would hit an item that does not exist. `retryFailed()` sends both in order; `remove(id)` of the dead one releases the rest. Other keys are not held. Within a key, priority does not change the order.

### Store the queue in a file or shared_preferences

```dart
Future<void> save(List<MutationEntry> entries) => prefs.setString('queue', encodeEntries(entries));
```

Implement `load`, `save` and `clear`. Keep the order, and replace the whole list at once.

### Show the number of waiting changes

```dart
StreamBuilder<MutationEvent>(
  stream: queue.events,
  builder: (context, _) => Text('${queue.entries.where(isWaiting).length} waiting'),
)
```

Every change of the queue after loading sends an event.

### Pause while offline

```dart
queue.pause(); // Connection lost. New writes are still stored.
await queue.resume(ignoreBackoff: true); // Connection back: sends now.
```

### Handle conflicts

```dart
MutationQueue(
  storage: storage,
  executor: send,
  onConflict: (context) => context.entry.type == 'todo.delete'
      ? ConflictStrategy.serverWins
      : ConflictStrategy.manual,
);
```

## Options

| Conflict strategy | Effect |
| --- | --- |
| `manual` (default) | Dead letter, no rollback |
| `serverWins` | Rollback, then the entry is done |
| `clientWins` | Sends the same entry again at once, while attempts are left |
| `retry` | Sends it again after the backoff, while attempts are left |

| `MutationQueue` option | Default | Meaning |
| --- | --- | --- |
| `retryPolicy` | 1 s, doubled, at most 5 min | `RetryPolicy(baseDelay, maxDelay, backoffMultiplier, jitterRatio, jitterSeed)` |
| `defaultMaxAttempts` | 5 | Attempts before a dead letter |
| `retainCompleted` | `false` | Keep completed entries |
| `clock`, `idGenerator` | device time, built in | Replace them in tests |

`MutationPriority` is `low`, `normal`, `high` or `critical`. Higher goes first, then the order of adding.

## Troubleshooting

| Problem | Reason |
| --- | --- |
| Nothing is sent | `flush` was not called, or the queue is paused |
| A retry does not happen | It is not due yet. Call `flush` later, or with `ignoreBackoff: true` |
| One write is never sent | An earlier one with its `orderingKey` is a dead letter. See `deadLetterEntries` |
| Writes are dead letters after being offline | Each attempt counted. `pause` while offline |
| A callback error is not thrown | It arrives as `MutationCallbackErrorEvent` on `events` |
| The screen has no optimistic change after a restart | `onOptimisticApply` runs once. Rebuild from `queue.entries` after `initialize` |
| `retryFailed` does not restore the local change | Apply it again on `MutationRetriedEvent` |
| `entries` is empty at start | Call `await queue.initialize()` first |

## What is tested

- Slow and failing storage, callbacks that throw, overlapping `flush`, `enqueue`, `remove`, `clear` and `dispose`.
- Order with retries and dead letters, restarts, and a device clock that jumps back. Time is a fake clock, so no test waits for a retry.
- The Dart VM, Chrome with JavaScript and Chrome with WebAssembly.

Not tested yet: real devices, Windows, and a process killed during a write to disk.

## Contributing and license

Issues and pull requests are welcome: see [CONTRIBUTING.md](https://github.com/alisinaee/mutation_sync/blob/main/CONTRIBUTING.md). MIT license.

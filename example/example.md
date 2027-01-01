# Recipes

> **More Flutter & Dart packages:** [alisinaee.github.io/packages](https://alisinaee.github.io/packages/) · [README](../README.md)

[example.dart](example.dart) is a complete program: run it with `dart run example/example.dart`.

## Set up a queue

```dart
final queue = MutationQueue(
  storage: FileStorage(File('$folder/queue.json')),
  executor: (entry) async {
    try {
      final status = await post(
        entry.type,
        entry.payload,
        idempotencyKey: entry.idempotencyKey ?? entry.id,
      ).timeout(const Duration(seconds: 20));
      if (status < 300) return const MutationResult.success();
      if (status == 409) return const MutationResult.conflict('conflict');
      if (status == 429 || status >= 500) return MutationResult.retryableFailure('HTTP $status');
      return MutationResult.permanentFailure('HTTP $status');
    } on Exception catch (error) {
      return MutationResult.retryableFailure(error);
    }
  },
);
await queue.initialize();
```

`post` is your own HTTP call.

## Send retries when they are due

The queue has no timers. A periodic flush is enough for most apps:

```dart
final timer = Timer.periodic(const Duration(seconds: 10), (_) => queue.flush());
// Later: timer.cancel(); await queue.dispose();
```

## Optimistic update with rollback

Put what you need for the undo into the payload.

```dart
final queue = MutationQueue(
  storage: storage,
  executor: send,
  onOptimisticApply: (entry) {
    titles[entry.payload['id'] as String] = entry.payload['title'] as String;
  },
  onRollback: (entry, reason) {
    final id = entry.payload['id'] as String;
    final before = entry.payload['before'] as String?;
    before == null ? titles.remove(id) : titles[id] = before;
  },
);

await queue.enqueue(
  type: 'todo.rename',
  payload: {'id': 't1', 'title': 'Tea', 'before': titles['t1']},
  orderingKey: 'todo:t1',
);
```

`onOptimisticApply` runs once, in `enqueue`. If `titles` lives only in memory, apply `queue.entries` again after a restart. A rollback that had not run when the app died does not run later.

## Ordered writes for one item

```dart
await queue.enqueue(type: 'todo.create', payload: {'id': 't1'}, orderingKey: 'todo:t1');
await queue.enqueue(type: 'todo.delete', payload: {'id': 't1'}, orderingKey: 'todo:t1');

// The create was rejected: both are still there, and the delete is not sent.
for (final dead in queue.deadLetterEntries) {
  await queue.remove(dead.id); // Or: await queue.retryFailed();
}
```

## Storage in a file

Write to a second file and rename it, so a crash never leaves half a list.

```dart
class FileStorage implements MutationStorage {
  FileStorage(this.file);

  final File file;

  @override
  Future<List<MutationEntry>> load() async =>
      await file.exists() ? decodeEntries(await file.readAsString()) : [];

  @override
  Future<void> save(List<MutationEntry> entries) async {
    final next = File('${file.path}.tmp');
    await next.writeAsString(encodeEntries(entries), flush: true);
    await next.rename(file.path);
  }

  @override
  Future<void> clear() async {
    if (await file.exists()) await file.delete();
  }
}
```

## Storage in shared_preferences

Add `shared_preferences` to your app. This package does not depend on it.

```dart
class PreferencesStorage implements MutationStorage {
  final _preferences = SharedPreferencesAsync();
  static const _key = 'mutation_queue';

  @override
  Future<List<MutationEntry>> load() async =>
      decodeEntries(await _preferences.getString(_key) ?? '[]');

  @override
  Future<void> save(List<MutationEntry> entries) =>
      _preferences.setString(_key, encodeEntries(entries));

  @override
  Future<void> clear() => _preferences.remove(_key);
}
```

## Number of waiting changes in the UI

```dart
bool isWaiting(MutationEntry entry) =>
    entry.status != MutationStatus.completed && entry.status != MutationStatus.deadLetter;

class WaitingBadge extends StatelessWidget {
  const WaitingBadge(this.queue, {super.key});

  final MutationQueue queue;

  @override
  Widget build(BuildContext context) => StreamBuilder<MutationEvent>(
        stream: queue.events,
        builder: (context, _) => Text('${queue.entries.where(isWaiting).length} waiting'),
      );
}
```

Call `await queue.initialize()` before you show it.

## Pause while offline

With [connectivity_plus](https://pub.dev/packages/connectivity_plus) in your app. This package does not depend on it.

```dart
Future<StreamSubscription<Object>> followConnection(MutationQueue queue) async {
  Future<void> apply(List<ConnectivityResult> results) async {
    if (results.contains(ConnectivityResult.none)) {
      queue.pause();
    } else {
      await queue.resume(ignoreBackoff: true);
    }
  }

  final connectivity = Connectivity();
  await apply(await connectivity.checkConnectivity());
  return connectivity.onConnectivityChanged.listen(apply);
}
```

A network is not the same as a server that answers. Keep the periodic flush too.

## Conflicts

```dart
final queue = MutationQueue(
  storage: storage,
  executor: send,
  onConflict: (context) {
    // The server's copy is newer: take it.
    if (context.serverPayload?['locked'] == true) return ConflictStrategy.serverWins;
    // Otherwise let the user decide.
    return ConflictStrategy.manual;
  },
);

queue.events.listen((event) {
  if (event is MutationCompletedEvent && event.serverPayload != null) {
    showServerCopy(event.serverPayload!);
  }
});
```

- `manual`: show `queue.deadLetterEntries`. To send your version again, call `retryFailed()`. To drop it, call `remove(id)` and undo your local change yourself.
- `clientWins` sends the same payload again at once. It helps only if your executor then overwrites, for example when `entry.attemptCount > 1`.
- To merge, return `serverWins` and enqueue a new write with the merged payload. It goes to the end of its `orderingKey`.

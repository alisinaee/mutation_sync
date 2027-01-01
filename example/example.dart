import 'package:mutation_sync/mutation_sync.dart';

Future<void> main() async {
  // Shared storage simulates local disk/database persistence across restarts.
  final storage = InMemoryMutationStorage();
  final localTodos = <String, Map<String, dynamic>>{};
  var online = false;
  var now = DateTime.utc(2026, 6, 1, 9, 0, 0);

  MutationQueue createQueue({required bool Function() isOnline}) {
    return MutationQueue(
      storage: storage,
      clock: () => now,
      defaultMaxAttempts: 3,
      retryPolicy: const RetryPolicy(
        baseDelay: Duration(seconds: 2),
        maxDelay: Duration(seconds: 30),
        backoffMultiplier: 2,
        jitterRatio: 0.1,
        jitterSeed: 7,
      ),
      onOptimisticApply: (entry) {
        if (entry.type == 'todo.create') {
          final id = entry.payload['id'] as String;
          localTodos[id] = Map<String, dynamic>.from(entry.payload);
        }
      },
      onRollback: (entry, reason) {
        if (entry.type == 'todo.create') {
          final id = entry.payload['id'] as String;
          localTodos.remove(id);
          print('Rolled back ${entry.id} ($id): $reason');
        }
      },
      executor: (entry) async {
        if (entry.payload['invalid'] == true) {
          return const MutationResult.permanentFailure('HTTP 400 Bad Request');
        }
        if (!isOnline()) {
          return const MutationResult.retryableFailure('Network offline');
        }
        return MutationResult.success(serverPayload: entry.payload);
      },
    );
  }

  final queue = createQueue(isOnline: () => online);
  final sub = queue.events.listen((event) {
    print('[event] ${event.runtimeType}');
  });

  await queue.initialize();

  // 1. Enqueue with idempotency deduplication.
  final first = await queue.enqueue(
    type: 'todo.create',
    payload: const {'id': 't-1', 'title': 'Write documentation'},
    idempotencyKey: 'create-t-1',
    orderingKey: 'todo:t-1',
    priority: MutationPriority.high,
  );
  final duplicate = await queue.enqueue(
    type: 'todo.create',
    payload: const {'id': 't-1', 'title': 'Write documentation'},
    idempotencyKey: 'create-t-1',
    orderingKey: 'todo:t-1',
    priority: MutationPriority.high,
  );
  print('Deduplicated: ${first.id == duplicate.id}');

  // 2. Permanent failure triggers automatic rollback.
  await queue.enqueue(
    type: 'todo.create',
    payload: const {'id': 't-bad', 'title': 'Invalid', 'invalid': true},
    priority: MutationPriority.low,
  );

  // A rename of the same item waits until its create has been sent.
  await queue.enqueue(
    type: 'todo.rename',
    payload: const {'id': 't-1', 'title': 'Write the docs'},
    orderingKey: 'todo:t-1',
  );

  // 3. Flush while offline: t-1 backs off, t-bad dead-letters and rolls back.
  final offlineSummary = await queue.flush();
  print('Offline flush: $offlineSummary');
  print('Local todos after offline flush: ${localTodos.keys.toList()}');
  await queue.dispose();
  await sub.cancel();

  // 4. Reload queue from persisted storage after simulated restart.
  final reloaded = createQueue(isOnline: () => online);
  await reloaded.initialize();
  print('Reloaded entries: ${reloaded.length}');

  // Advance clock past backoff delay and come back online.
  now = now.add(const Duration(seconds: 10));
  reloaded.pause(); // Still offline: nothing is sent, no attempts are used.
  await reloaded.flush();
  online = true;

  final onlineSummary = await reloaded.resume();
  print('Online flush: $onlineSummary');
  print('Final local todos: ${localTodos.keys.toList()}');
  print('Dead-letter count: ${reloaded.deadLetterEntries.length}');

  await reloaded.dispose();
}

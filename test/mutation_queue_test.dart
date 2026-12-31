import 'dart:async';

import 'package:offline_mutation_queue/offline_mutation_queue.dart';
import 'package:test/test.dart';

void main() {
  group('MutationQueue', () {
    test('dispatches entries in priority order with stable FIFO tie-breaking',
        () async {
      final storage = InMemoryMutationStorage();
      final executedOrder = <String>[];
      final fixedTime = DateTime.utc(2026, 6, 1, 10, 0, 0);

      final queue = MutationQueue(
        storage: storage,
        clock: () => fixedTime,
        executor: (entry) async {
          executedOrder.add(entry.id);
          return const MutationResult.success();
        },
      );

      await queue.enqueue(
        id: 'low-1',
        type: 'op',
        priority: MutationPriority.low,
      );
      await queue.enqueue(
        id: 'normal-1',
        type: 'op',
        priority: MutationPriority.normal,
      );
      await queue.enqueue(
        id: 'high-1',
        type: 'op',
        priority: MutationPriority.high,
      );
      await queue.enqueue(
        id: 'normal-2',
        type: 'op',
        priority: MutationPriority.normal,
      );
      await queue.enqueue(
        id: 'critical-1',
        type: 'op',
        priority: MutationPriority.critical,
      );
      await queue.enqueue(
        id: 'high-2',
        type: 'op',
        priority: MutationPriority.high,
      );

      final summary = await queue.flush();
      expect(summary.completed, equals(6));
      expect(
        executedOrder,
        equals([
          'critical-1',
          'high-1',
          'high-2',
          'normal-1',
          'normal-2',
          'low-1',
        ]),
      );
      expect(queue.isEmpty, isTrue);
      await queue.dispose();
    });

    test('deduplicates entries with the same idempotencyKey', () async {
      final storage = InMemoryMutationStorage();
      var optimisticCalls = 0;
      final events = <MutationEvent>[];

      final queue = MutationQueue(
        storage: storage,
        onOptimisticApply: (_) => optimisticCalls++,
        executor: (_) async => const MutationResult.success(),
      );
      final sub = queue.events.listen(events.add);

      final first = await queue.enqueue(
        type: 'order.submit',
        payload: const {'amount': 50},
        idempotencyKey: 'order-abc',
      );
      final second = await queue.enqueue(
        type: 'order.submit',
        payload: const {'amount': 50},
        idempotencyKey: 'order-abc',
      );

      expect(second.id, equals(first.id));
      expect(queue.length, equals(1));
      expect(optimisticCalls, equals(1));

      await Future<void>.delayed(Duration.zero);
      final enqueuedEvents = events.whereType<MutationEnqueuedEvent>().toList();
      expect(enqueuedEvents.length, equals(2));
      expect(enqueuedEvents[0].deduplicated, isFalse);
      expect(enqueuedEvents[1].deduplicated, isTrue);

      await sub.cancel();
      await queue.dispose();
    });

    test('schedules exponential retries and dead-letters after maxAttempts',
        () async {
      final storage = InMemoryMutationStorage();
      var now = DateTime.utc(2026, 6, 1, 12, 0, 0);
      final rolledBack = <String>[];

      final queue = MutationQueue(
        storage: storage,
        clock: () => now,
        defaultMaxAttempts: 3,
        retryPolicy: const RetryPolicy(
          baseDelay: Duration(seconds: 5),
          maxDelay: Duration(seconds: 60),
          backoffMultiplier: 2,
        ),
        onRollback: (entry, _) => rolledBack.add(entry.id),
        executor: (_) async =>
            const MutationResult.retryableFailure('HTTP 503'),
      );

      await queue.enqueue(id: 'm-1', type: 'sync.push');

      // Attempt 1 fails -> backoff 5s.
      final f1 = await queue.flush();
      expect(f1.retried, equals(1));
      expect(f1.deadLettered, equals(0));
      expect(
        queue.entries.single.nextAttemptAt,
        equals(now.add(const Duration(seconds: 5))),
      );

      // Too early: skipped due to backoff.
      now = now.add(const Duration(seconds: 3));
      final skipped = await queue.flush();
      expect(skipped.skipped, equals(1));
      expect(queue.entries.single.attemptCount, equals(1));

      // Attempt 2 fails -> backoff 10s.
      now = now.add(const Duration(seconds: 2));
      final f2 = await queue.flush();
      expect(f2.retried, equals(1));
      expect(
        queue.entries.single.nextAttemptAt,
        equals(now.add(const Duration(seconds: 10))),
      );

      // Force attempt 3 with ignoreBackoff -> dead-letter + rollback.
      final f3 = await queue.flush(ignoreBackoff: true);
      expect(f3.deadLettered, equals(1));
      expect(queue.deadLetterEntries.single.id, equals('m-1'));
      expect(queue.deadLetterEntries.single.attemptCount, equals(3));
      expect(queue.deadLetterEntries.single.lastError, equals('HTTP 503'));
      expect(rolledBack, equals(['m-1']));

      await queue.dispose();
    });

    test('honors retryAfter override and catches uncaught executor exceptions',
        () async {
      final storage = InMemoryMutationStorage();
      final now = DateTime.utc(2026, 6, 1, 12, 0, 0);
      var callCount = 0;

      final queue = MutationQueue(
        storage: storage,
        clock: () => now,
        executor: (entry) async {
          callCount++;
          if (callCount == 1) {
            return const MutationResult.retryableFailure(
              'rate limited',
              retryAfter: Duration(seconds: 42),
            );
          }
          throw StateError('socket reset');
        },
      );

      await queue.enqueue(id: 'a', type: 'op');
      await queue.enqueue(id: 'b', type: 'op');

      final summary = await queue.flush();
      expect(summary.retried, equals(2));

      final byId = {for (final e in queue.entries) e.id: e};
      expect(
        byId['a']!.nextAttemptAt,
        equals(now.add(const Duration(seconds: 42))),
      );
      expect(byId['b']!.lastError, contains('socket reset'));
      await queue.dispose();
    });

    test('optimistically applies and rolls back on permanent failure',
        () async {
      final storage = InMemoryMutationStorage();
      final localState = <String, String>{};
      final events = <MutationEvent>[];

      final queue = MutationQueue(
        storage: storage,
        onOptimisticApply: (entry) {
          localState[entry.payload['id'] as String] =
              entry.payload['title'] as String;
        },
        onRollback: (entry, _) {
          localState.remove(entry.payload['id'] as String);
        },
        executor: (_) async =>
            const MutationResult.permanentFailure('HTTP 422'),
      );
      final sub = queue.events.listen(events.add);

      await queue.enqueue(
        id: 'm-bad',
        type: 'todo.create',
        payload: const {'id': 't-9', 'title': 'Draft'},
      );
      expect(localState['t-9'], equals('Draft'));

      final summary = await queue.flush();
      expect(summary.deadLettered, equals(1));
      expect(localState, isEmpty);
      expect(queue.deadLetterEntries.single.status, MutationStatus.deadLetter);

      await Future<void>.delayed(Duration.zero);
      expect(events.whereType<MutationOptimisticAppliedEvent>(), hasLength(1));
      expect(events.whereType<MutationRolledBackEvent>(), hasLength(1));
      expect(events.whereType<MutationDeadLetterEvent>(), hasLength(1));

      await sub.cancel();
      await queue.dispose();
    });

    test('persists entries across instances and recovers inFlight entries',
        () async {
      final storage = InMemoryMutationStorage();
      final baseTime = DateTime.utc(2026, 6, 1, 8, 0, 0);

      // Seed storage with one pending and one stale inFlight entry.
      await storage.save([
        MutationEntry(
          id: 'stale',
          type: 'post.create',
          status: MutationStatus.inFlight,
          attemptCount: 1,
          createdAt: baseTime,
        ),
        MutationEntry(
          id: 'queued',
          type: 'post.update',
          status: MutationStatus.pending,
          createdAt: baseTime.add(const Duration(seconds: 1)),
        ),
      ]);

      final executed = <String>[];
      final queue1 = MutationQueue(
        storage: storage,
        executor: (entry) async {
          executed.add(entry.id);
          return const MutationResult.success();
        },
      );

      await queue1.initialize();
      expect(queue1.entries.first.id, equals('stale'));
      expect(queue1.entries.first.status, equals(MutationStatus.pending));
      await queue1.enqueue(id: 'later', type: 'post.like');
      await queue1.dispose();

      // Reload into a brand new queue instance.
      final queue2 = MutationQueue(
        storage: storage,
        executor: (entry) async {
          executed.add(entry.id);
          return const MutationResult.success();
        },
      );

      await queue2.initialize();
      expect(
        queue2.entries.map((e) => e.id).toList(),
        equals(['stale', 'queued', 'later']),
      );

      await queue2.flush();
      expect(executed, equals(['stale', 'queued', 'later']));
      expect(await storage.load(), isEmpty);
      await queue2.dispose();
    });

    test('supports all conflict resolution strategies', () async {
      final storage = InMemoryMutationStorage();
      final now = DateTime.utc(2026, 6, 1, 15, 0, 0);
      final rolledBack = <String>[];
      final events = <MutationEvent>[];
      final strategies = <String, ConflictStrategy>{
        'cw': ConflictStrategy.clientWins,
        'sw': ConflictStrategy.serverWins,
        'rt': ConflictStrategy.retry,
        'mn': ConflictStrategy.manual,
      };
      var clientWinsAttempts = 0;

      final queue = MutationQueue(
        storage: storage,
        clock: () => now,
        onRollback: (entry, _) => rolledBack.add(entry.id),
        onConflict: (context) => strategies[context.entry.id]!,
        executor: (entry) async {
          if (entry.id == 'cw') {
            clientWinsAttempts++;
            if (clientWinsAttempts == 1) {
              return const MutationResult.conflict(
                'version mismatch',
                serverPayload: {'version': 2},
              );
            }
            return const MutationResult.success(
              serverPayload: {'version': 3},
            );
          }
          return const MutationResult.conflict(
            '409 conflict',
            serverPayload: {'server': true},
          );
        },
      );
      final sub = queue.events.listen(events.add);

      await queue.enqueue(id: 'cw', type: 'doc.save');
      await queue.enqueue(id: 'sw', type: 'doc.save');
      await queue.enqueue(id: 'rt', type: 'doc.save');
      await queue.enqueue(id: 'mn', type: 'doc.save');

      final summary = await queue.flush();
      expect(summary.conflicts, equals(4));
      expect(summary.completed, equals(2)); // cw + sw
      expect(summary.retried, equals(1)); // rt
      expect(summary.deadLettered, equals(1)); // mn
      expect(clientWinsAttempts, equals(2));
      expect(rolledBack, equals(['sw']));

      final remaining = {for (final e in queue.entries) e.id: e.status};
      expect(remaining['rt'], equals(MutationStatus.failed));
      expect(remaining['mn'], equals(MutationStatus.deadLetter));
      expect(remaining.containsKey('cw'), isFalse);
      expect(remaining.containsKey('sw'), isFalse);

      await Future<void>.delayed(Duration.zero);
      expect(events.whereType<MutationConflictEvent>(), hasLength(4));

      await sub.cancel();
      await queue.dispose();
    });

    test('retryFailed, remove, clear, retainCompleted, and dispose work',
        () async {
      final storage = InMemoryMutationStorage();
      var shouldFail = true;

      final queue = MutationQueue(
        storage: storage,
        retainCompleted: true,
        executor: (_) async => shouldFail
            ? const MutationResult.permanentFailure('boom')
            : const MutationResult.success(),
      );

      await queue.enqueue(id: 'x', type: 'job');
      await queue.enqueue(id: 'y', type: 'job');
      await queue.flush();
      expect(queue.deadLetterEntries.length, equals(2));

      expect(await queue.remove('y'), isTrue);
      expect(await queue.remove('missing'), isFalse);

      shouldFail = false;
      final retried = await queue.retryFailed();
      expect(retried, equals(1));
      await queue.flush();

      expect(queue.entries.single.id, equals('x'));
      expect(queue.entries.single.status, equals(MutationStatus.completed));

      await queue.clear();
      expect(queue.isEmpty, isTrue);

      await queue.dispose();
      await queue.dispose(); // idempotent
      expect(queue.isDisposed, isTrue);
      expect(
        () => queue.enqueue(type: 'after.dispose'),
        throwsStateError,
      );
    });

    test('concurrent flush calls share a single-flight execution', () async {
      final storage = InMemoryMutationStorage();
      final completer = Completer<MutationResult>();
      var invocations = 0;

      final queue = MutationQueue(
        storage: storage,
        executor: (_) {
          invocations++;
          return completer.future;
        },
      );

      await queue.enqueue(id: 'one', type: 'op');

      final f1 = queue.flush();
      final f2 = queue.flush();
      expect(queue.isFlushing, isTrue);

      completer.complete(const MutationResult.success());
      final results = await Future.wait([f1, f2]);

      expect(invocations, equals(1));
      expect(results[0].completed, equals(1));
      expect(results[1].completed, equals(1));
      expect(queue.isFlushing, isFalse);

      await queue.dispose();
    });

    test('broadcast events stream supports multiple listeners', () async {
      final storage = InMemoryMutationStorage();
      final queue = MutationQueue(
        storage: storage,
        executor: (_) async => const MutationResult.success(),
      );

      final logA = <MutationEvent>[];
      final logB = <MutationEvent>[];
      final subA = queue.events.listen(logA.add);
      final subB = queue.events.listen(logB.add);

      await queue.enqueue(id: 'e-1', type: 'ping');
      await queue.flush();
      await Future<void>.delayed(Duration.zero);

      expect(logA.length, equals(3)); // enqueued, started, completed
      expect(logB.length, equals(3));
      expect(logA[0], isA<MutationEnqueuedEvent>());
      expect(logA[1], isA<MutationStartedEvent>());
      expect(logA[2], isA<MutationCompletedEvent>());

      await subA.cancel();
      await subB.cancel();
      await queue.dispose();
    });
  });
}

import 'dart:async';

import 'package:mutation_sync/mutation_sync.dart';
import 'package:test/test.dart';

import 'support.dart';

Future<void> tick() => Future<void>.delayed(const Duration(milliseconds: 1));

Future<MutationResult> ok(MutationEntry _) async => const MutationResult.success();

void main() {
  group('storage', () {
    test('a slow save never overwrites a newer one', () async {
      final storage = TestStorage();
      final queue = MutationQueue(storage: storage, executor: ok);
      await queue.initialize();
      final gate = storage.holdNextSave();
      final a = queue.enqueue(id: 'a', type: 'op');
      await tick();
      final b = queue.enqueue(id: 'b', type: 'op');
      await tick();
      gate.complete();
      await Future.wait([a, b]);
      expect((await storage.load()).map((e) => e.id), ['a', 'b']);
    });

    test('a slow save does not bring cleared entries back', () async {
      final storage = TestStorage();
      final queue = MutationQueue(storage: storage, executor: ok);
      await queue.initialize();
      final gate = storage.holdNextSave();
      final a = queue.enqueue(id: 'a', type: 'op');
      await tick();
      final cleared = queue.clear();
      await tick();
      gate.complete();
      await Future.wait([a, cleared]);
      expect(await storage.load(), isEmpty);
    });

    test('enqueue that cannot be stored throws and queues nothing', () async {
      final storage = TestStorage();
      var sent = 0;
      final queue = MutationQueue(
        storage: storage,
        executor: (_) async {
          sent++;
          return const MutationResult.success();
        },
      );
      storage.failSaves = 1;
      await expectLater(queue.enqueue(type: 'op', idempotencyKey: 'k'), throwsStateError);
      expect(queue.length, 0);
      await queue.flush();
      expect(sent, 0);
      await queue.enqueue(type: 'op', idempotencyKey: 'k');
      expect(await storage.load(), hasLength(1));
    });

    test('a payload that is not JSON does not poison later saves', () async {
      final queue = MutationQueue(storage: InMemoryMutationStorage(), executor: ok);
      await expectLater(
        queue.enqueue(type: 'op', payload: {'at': DateTime(2026)}),
        throwsA(isA<Object>()),
      );
      await queue.enqueue(type: 'op');
      expect(queue.length, 1);
    });

    test('a failed save before sending leaves the entry sendable', () async {
      final storage = TestStorage();
      final queue = MutationQueue(storage: storage, executor: ok);
      await queue.enqueue(type: 'op');
      storage.failSaves = 1;
      await expectLater(queue.flush(), throwsStateError);
      expect((await queue.flush()).completed, 1);
    });

    test('a failed save after a rejection still rolls back', () async {
      final storage = TestStorage();
      final rolledBack = <String>[];
      final queue = MutationQueue(
        storage: storage,
        onRollback: (e, _) => rolledBack.add(e.id),
        executor: (_) async {
          storage.failSaves = 1;
          return const MutationResult.permanentFailure('no');
        },
      );
      await queue.enqueue(id: 'a', type: 'op');
      await expectLater(queue.flush(), throwsStateError);
      expect(rolledBack, ['a']);
    });

    test('a failed save is not written back by the save queued behind it', () async {
      final storage = TestStorage();
      final queue = MutationQueue(storage: storage, executor: ok);
      await queue.initialize();
      final gate = storage.holdNextSave();
      storage.failSaves = 1;
      final a = expectLater(queue.enqueue(id: 'a', type: 'op'), throwsStateError);
      await tick();
      final b = queue.enqueue(id: 'b', type: 'op');
      await tick();
      gate.complete();
      await Future.wait([a, b]);
      expect((await storage.load()).map((e) => e.id), ['b']);
    });

    test('initialize can be tried again after a failed load', () async {
      final storage = TestStorage()..failLoads = 1;
      final queue = MutationQueue(storage: storage, executor: ok);
      await expectLater(queue.initialize(), throwsStateError);
      await queue.initialize();
    });
  });

  group('callbacks that throw', () {
    test('onOptimisticApply: enqueue still succeeds, the write is stored', () async {
      final queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        onOptimisticApply: (_) => throw StateError('ui'),
        executor: ok,
      );
      final entry = await queue.enqueue(type: 'op');
      expect(queue.entries.single.id, entry.id);
    });

    test('onRollback: the flush goes on', () async {
      final queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        onRollback: (_, __) => throw StateError('ui'),
        executor: (e) async => e.id == 'a'
            ? const MutationResult.permanentFailure('no')
            : const MutationResult.success(),
      );
      await queue.enqueue(id: 'a', type: 'op');
      await queue.enqueue(id: 'b', type: 'op');
      final summary = await queue.flush();
      expect(summary.deadLettered, 1);
      expect(summary.completed, 1);
    });

    test('onConflict: the entry becomes a dead letter, not stuck inFlight', () async {
      final queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        onConflict: (_) => throw StateError('resolver'),
        executor: (_) async => const MutationResult.conflict('409'),
      );
      await queue.enqueue(type: 'op');
      await queue.flush();
      expect(queue.entries.single.status, MutationStatus.deadLetter);
    });
  });

  group('overlapping calls', () {
    test('an async optimistic apply finishes before the entry is sent', () async {
      final log = <String>[];
      final gate = Completer<void>();
      final queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        onOptimisticApply: (_) async {
          await gate.future;
          log.add('applied');
        },
        executor: (_) async {
          log.add('sent');
          return const MutationResult.success();
        },
      );
      final added = queue.enqueue(type: 'op');
      final flushed = queue.flush();
      await tick();
      gate.complete();
      await added;
      await flushed;
      expect(log, ['applied', 'sent']);
    });

    test('flush awaited inside the executor does not deadlock', () async {
      late final MutationQueue queue;
      queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        executor: (_) async {
          await queue.flush();
          return const MutationResult.success();
        },
      );
      await queue.enqueue(type: 'op');
      expect((await queue.flush().timeout(const Duration(seconds: 1))).completed, 1);
    });

    test('dispose waits for the running request and its save', () async {
      final storage = InMemoryMutationStorage();
      final gate = Completer<MutationResult>();
      final queue = MutationQueue(storage: storage, executor: (_) => gate.future);
      await queue.enqueue(type: 'op');
      final flushed = queue.flush();
      await tick();
      var disposed = false;
      final dispose = queue.dispose().then((_) => disposed = true);
      await tick();
      expect(disposed, isFalse);
      gate.complete(const MutationResult.success());
      await dispose;
      await flushed;
      expect(await storage.load(), isEmpty);
    });

    test('flush(ignoreBackoff: true) is honoured while a flush runs', () async {
      final gate = Completer<MutationResult>();
      final now = DateTime.utc(2026);
      final sent = <String>[];
      final queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        clock: () => now,
        executor: (e) async {
          sent.add(e.id);
          if (e.id == 'slow') return gate.future;
          return const MutationResult.retryableFailure('503');
        },
      );
      await queue.enqueue(id: 'waiting', type: 'op');
      await queue.flush();
      await queue.enqueue(id: 'slow', type: 'op', priority: MutationPriority.high);
      final first = queue.flush();
      await tick();
      final second = queue.flush(ignoreBackoff: true);
      gate.complete(const MutationResult.success());
      await Future.wait([first, second]);
      expect(sent, ['waiting', 'slow', 'waiting']);
    });

    test('a removed entry is not sent again by clientWins', () async {
      late final MutationQueue queue;
      var sent = 0;
      queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        defaultConflictStrategy: ConflictStrategy.clientWins,
        executor: (e) async {
          sent++;
          await queue.remove(e.id);
          return const MutationResult.conflict('409');
        },
      );
      await queue.enqueue(type: 'op');
      await queue.flush();
      expect(sent, 1);
    });
  });

  group('more overlap', () {
    test('an entry removed during onConflict is not sent again', () async {
      late final MutationQueue queue;
      var sent = 0;
      queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        onConflict: (context) async {
          await queue.remove(context.entry.id);
          return ConflictStrategy.clientWins;
        },
        executor: (_) async {
          sent++;
          return const MutationResult.conflict('409');
        },
      );
      await queue.enqueue(type: 'op');
      await queue.flush();
      expect(sent, 1);
    });

    test('a flush from a timer started in the executor reports its work', () async {
      late final MutationQueue queue;
      final later = Completer<FlushSummary>();
      queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        executor: (e) async {
          if (e.id == 'a') {
            Timer(const Duration(milliseconds: 5), () async {
              await queue.enqueue(id: 'b', type: 'op');
              later.complete(await queue.flush());
            });
          }
          return const MutationResult.success();
        },
      );
      await queue.enqueue(id: 'a', type: 'op');
      await queue.flush();
      expect((await later.future).completed, 1);
    });

    test('enqueue refuses values that could not be loaded again', () async {
      final queue = MutationQueue(storage: InMemoryMutationStorage(), executor: ok);
      await expectLater(queue.enqueue(type: 'op', maxAttempts: 0), throwsArgumentError);
      await expectLater(queue.enqueue(type: ''), throwsArgumentError);
      await expectLater(queue.enqueue(type: 'op', id: ''), throwsArgumentError);
      expect(queue.isEmpty, isTrue);
    });
  });

  group('time and data', () {
    test('order does not depend on the device clock', () async {
      var now = DateTime.utc(2026, 1, 2);
      final sent = <String>[];
      final queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        clock: () => now,
        executor: (e) async {
          sent.add(e.id);
          return const MutationResult.success();
        },
      );
      await queue.enqueue(id: 'create', type: 'op');
      now = DateTime.utc(2026, 1, 1);
      await queue.enqueue(id: 'update', type: 'op');
      await queue.flush();
      expect(sent, ['create', 'update']);
    });

    test('a clock that jumps back does not freeze a retry', () async {
      var now = DateTime.utc(2026, 1, 2);
      final queue = MutationQueue(
        storage: InMemoryMutationStorage(),
        clock: () => now,
        executor: (_) async => const MutationResult.retryableFailure('503'),
      );
      await queue.enqueue(type: 'op');
      await queue.flush();
      now = DateTime.utc(2026, 1, 1);
      expect((await queue.flush()).retried, 1);
    });

    test('payload is copied when enqueue is called', () async {
      final queue = MutationQueue(storage: InMemoryMutationStorage(), executor: ok);
      final payload = <String, dynamic>{'n': 1};
      final added = queue.enqueue(type: 'op', payload: payload);
      payload['n'] = 2;
      expect((await added).payload['n'], 1);
    });

    test('nested payload values cannot be changed', () {
      final entry = MutationEntry(
        id: '1',
        type: 'op',
        createdAt: DateTime.utc(2026),
        payload: {
          'map': {'a': 1},
          'list': [1],
        },
      );
      expect(() => (entry.payload['map'] as Map)['a'] = 2, throwsUnsupportedError);
      expect(() => (entry.payload['list'] as List).add(2), throwsUnsupportedError);
    });

    test('decodeEntries reports bad values as FormatException', () {
      final good = MutationEntry(id: '1', type: 'op', createdAt: DateTime.utc(2026)).toJson();
      for (final bad in <Map<String, Object?>>[
        {'status': 'nope'},
        {'priority': 'nope'},
        {'id': ''},
        {'attemptCount': -1},
        {'maxAttempts': 0},
      ]) {
        expect(
          () => MutationEntry.fromJson({...good, ...bad}),
          throwsFormatException,
          reason: '$bad',
        );
      }
    });
  });
}

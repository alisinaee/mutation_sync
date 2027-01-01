import 'dart:async';

import 'package:mutation_sync/mutation_sync.dart';
import 'package:test/test.dart';

Future<void> tick() => Future<void>.delayed(const Duration(milliseconds: 1));

void main() {
  test('pause stops sending, resume flushes', () async {
    var sent = 0;
    final queue = MutationQueue(
      storage: InMemoryMutationStorage(),
      executor: (_) async {
        sent++;
        return const MutationResult.success();
      },
    );
    queue.pause();
    await queue.enqueue(type: 'op');
    final summary = await queue.flush(ignoreBackoff: true);
    expect(queue.isPaused, isTrue);
    expect(sent, 0);
    expect(summary.skipped, 1);
    expect((await queue.resume()).completed, 1);
    expect(queue.isPaused, isFalse);
  });

  test('pause during a request lets it finish and sends nothing more', () async {
    final gate = Completer<MutationResult>();
    var sent = 0;
    final queue = MutationQueue(
      storage: InMemoryMutationStorage(),
      defaultConflictStrategy: ConflictStrategy.clientWins,
      executor: (_) {
        sent++;
        return gate.future;
      },
    );
    await queue.enqueue(type: 'op');
    await queue.enqueue(type: 'op');
    final flushed = queue.flush();
    await tick();
    queue.pause();
    gate.complete(const MutationResult.conflict('409'));
    await flushed;
    expect(sent, 1);
    expect(queue.pendingEntries, hasLength(2));
  });

  test('a callback that throws is reported as an event', () async {
    final queue = MutationQueue(
      storage: InMemoryMutationStorage(),
      onOptimisticApply: (_) => throw StateError('ui'),
      executor: (_) async => const MutationResult.success(),
    );
    final errors = <MutationEvent>[];
    queue.events.listen(errors.add);
    await queue.enqueue(type: 'op');
    await tick();
    expect(errors.whereType<MutationCallbackErrorEvent>().single.error, isStateError);
    expect(errors.whereType<MutationOptimisticAppliedEvent>(), isEmpty);
  });

  test('a synchronous throw in the executor is a retry', () async {
    final queue = MutationQueue(
      storage: InMemoryMutationStorage(),
      executor: (_) => throw StateError('no socket'),
    );
    await queue.enqueue(type: 'op');
    expect((await queue.flush()).retried, 1);
  });

  test('two calls with one idempotency key queue one entry, even if saving is slow', () async {
    final queue = MutationQueue(
      storage: InMemoryMutationStorage(),
      executor: (_) async => const MutationResult.success(),
    );
    final both = await Future.wait([
      queue.enqueue(type: 'op', idempotencyKey: 'k'),
      queue.enqueue(type: 'op', idempotencyKey: 'k'),
    ]);
    expect(both[0].id, both[1].id);
    expect(queue.length, 1);
  });

  test('dispose sends nothing new', () async {
    var sent = 0;
    final gate = Completer<MutationResult>();
    final queue = MutationQueue(
      storage: InMemoryMutationStorage(),
      executor: (_) {
        sent++;
        return gate.future;
      },
    );
    await queue.enqueue(type: 'op');
    await queue.enqueue(type: 'op');
    final flushed = queue.flush();
    await tick();
    final done = queue.dispose();
    gate.complete(const MutationResult.success());
    await done;
    await flushed;
    expect(sent, 1);
  });

  test('dispose inside the executor does not deadlock', () async {
    late final MutationQueue queue;
    queue = MutationQueue(
      storage: InMemoryMutationStorage(),
      executor: (_) async {
        await queue.dispose();
        return const MutationResult.success();
      },
    );
    await queue.enqueue(type: 'op');
    expect((await queue.flush().timeout(const Duration(seconds: 1))).completed, 1);
  });
}

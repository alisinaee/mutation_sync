import 'dart:async';

import 'package:mutation_sync/mutation_sync.dart';
import 'package:test/test.dart';

void main() {
  late DateTime now;
  late List<String> sent;
  late Map<String, MutationResult> answers;
  late InMemoryMutationStorage storage;

  setUp(() {
    now = DateTime.utc(2026);
    sent = [];
    answers = {};
    storage = InMemoryMutationStorage();
  });

  MutationQueue open() => MutationQueue(
        storage: storage,
        clock: () => now,
        executor: (e) async {
          sent.add(e.id);
          return answers[e.id] ?? const MutationResult.success();
        },
      );

  Future<void> add(MutationQueue queue, String id, String? key, [MutationPriority? priority]) =>
      queue.enqueue(
        id: id,
        type: 'op',
        orderingKey: key,
        priority: priority ?? MutationPriority.normal,
      );

  test('a retry holds back its key and no others', () async {
    final queue = open();
    answers['create'] = const MutationResult.retryableFailure('503');
    await add(queue, 'create', 'item-1');
    await add(queue, 'update', 'item-1');
    await add(queue, 'other', 'item-2');
    await add(queue, 'free', null);

    final first = await queue.flush();
    expect(sent, ['create', 'other', 'free']);
    expect(first.skipped, 1);
    expect((await queue.flush()).skipped, 2);
    expect(sent, hasLength(3));

    // Forcing a retry does not pass the create either.
    await queue.flush(ignoreBackoff: true);
    expect(sent.last, 'create');
    expect(sent, isNot(contains('update')));

    answers.clear();
    now = now.add(const Duration(minutes: 10));
    sent.clear();
    await queue.flush();
    expect(sent, ['create', 'update']);
  });

  test('a later entry with a higher priority does not pass an earlier one', () async {
    final queue = open();
    await add(queue, 'create', 'k', MutationPriority.low);
    await add(queue, 'update', 'k', MutationPriority.critical);
    await add(queue, 'other', null);
    await queue.flush();
    expect(sent, ['other', 'create', 'update']);
  });

  test('a dead letter holds its key until it is retried', () async {
    final queue = open();
    answers['create'] = const MutationResult.permanentFailure('422');
    await add(queue, 'create', 'k');
    await add(queue, 'update', 'k');
    await queue.flush();
    await add(queue, 'delete', 'k');
    await queue.flush(ignoreBackoff: true);
    expect(sent, ['create']);

    answers.clear();
    await queue.retryFailed();
    await queue.flush();
    expect(sent, ['create', 'create', 'update', 'delete']);
  });

  test('removing a dead letter releases its key', () async {
    final queue = open();
    answers['create'] = const MutationResult.permanentFailure('422');
    await add(queue, 'create', 'k');
    await add(queue, 'update', 'k');
    await queue.flush();
    await queue.remove('create');
    await queue.flush();
    expect(sent, ['create', 'update']);
  });

  test('the key and the order survive a restart', () async {
    final first = open();
    answers['create'] = const MutationResult.retryableFailure('503');
    await add(first, 'create', 'k');
    await add(first, 'update', 'k', MutationPriority.high);
    await first.flush();
    await first.dispose();

    answers.clear();
    sent.clear();
    final second = open();
    await second.initialize();
    expect(second.entries.map((e) => e.orderingKey), ['k', 'k']);
    await second.flush(ignoreBackoff: true);
    expect(sent, ['create', 'update']);
  });

  test('JSON saved without the new fields still loads', () {
    final entries = decodeEntries(
      '[{"id":"1","type":"op","payload":{},"priority":"normal","status":"pending",'
      '"attemptCount":0,"maxAttempts":5,"createdAt":"2026-01-01T00:00:00.000Z"}]',
    );
    expect(entries.single.orderingKey, isNull);
    expect(entries.single.lastAttemptAt, isNull);
  });

  group('idempotency key', () {
    test('can be used again after success, unless retainCompleted', () async {
      for (final retain in [false, true]) {
        var calls = 0;
        final queue = MutationQueue(
          storage: InMemoryMutationStorage(),
          retainCompleted: retain,
          executor: (_) async {
            calls++;
            return const MutationResult.success();
          },
        );
        await queue.enqueue(type: 'op', idempotencyKey: 'k');
        await queue.flush();
        await queue.enqueue(type: 'op', idempotencyKey: 'k');
        await queue.flush();
        expect(calls, retain ? 1 : 2);
      }
    });

    test('returns the waiting or dead entry and ignores the new payload', () async {
      for (final answer in const [
        MutationResult.retryableFailure('503'),
        MutationResult.permanentFailure('422'),
      ]) {
        final queue = MutationQueue(
          storage: InMemoryMutationStorage(),
          executor: (_) async => answer,
        );
        await queue.enqueue(type: 'op', idempotencyKey: 'k', payload: {'v': 1});
        await queue.flush();
        final again = await queue.enqueue(type: 'op', idempotencyKey: 'k', payload: {'v': 2});
        expect(again.payload['v'], 1);
        expect(queue.length, 1);
      }
    });
  });
}

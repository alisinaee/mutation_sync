import 'package:offline_mutation_queue/offline_mutation_queue.dart';
import 'package:test/test.dart';

void main() {
  group('MutationEntry', () {
    test('toJson and fromJson preserve all fields in UTC', () {
      final createdAt = DateTime.utc(2026, 5, 10, 12, 30, 0);
      final nextAttemptAt = createdAt.add(const Duration(seconds: 15));

      final entry = MutationEntry(
        id: 'm-1',
        type: 'note.update',
        payload: {
          'title': 'Hello',
          'tags': ['a', 'b'],
          'meta': {'nested': 123},
        },
        idempotencyKey: 'idem-1',
        priority: MutationPriority.high,
        status: MutationStatus.failed,
        attemptCount: 2,
        maxAttempts: 5,
        createdAt: createdAt,
        nextAttemptAt: nextAttemptAt,
        lastError: 'timeout',
      );

      final roundTripped = MutationEntry.fromJson(entry.toJson());
      expect(roundTripped, equals(entry));
      expect(roundTripped.hashCode, equals(entry.hashCode));
      expect(roundTripped.createdAt.isUtc, isTrue);
      expect(roundTripped.nextAttemptAt?.isUtc, isTrue);
      expect(roundTripped.toString(), contains('note.update'));
    });

    test('defensively copies payload and makes it unmodifiable', () {
      final nested = <String, dynamic>{'count': 1};
      final source = <String, dynamic>{'nested': nested};
      final entry = MutationEntry(
        id: 'm-1',
        type: 'counter.inc',
        payload: source,
        createdAt: DateTime.utc(2026, 1, 1),
      );

      nested['count'] = 999;
      expect((entry.payload['nested'] as Map)['count'], equals(1));
      expect(
        () => entry.payload['extra'] = true,
        throwsUnsupportedError,
      );
    });

    test('copyWith clears nullable fields when flags are set', () {
      final entry = MutationEntry(
        id: 'm-1',
        type: 'todo.create',
        idempotencyKey: 'k-1',
        createdAt: DateTime.utc(2026, 1, 1),
        nextAttemptAt: DateTime.utc(2026, 1, 1, 0, 1),
        lastError: 'boom',
      );

      final cleared = entry.copyWith(
        clearIdempotencyKey: true,
        clearNextAttemptAt: true,
        clearLastError: true,
      );

      expect(cleared.idempotencyKey, isNull);
      expect(cleared.nextAttemptAt, isNull);
      expect(cleared.lastError, isNull);
    });

    test('fromJson throws FormatException on invalid payloads', () {
      expect(
        () => MutationEntry.fromJson({'id': 42}),
        throwsFormatException,
      );
      expect(
        () => MutationEntry.fromJson({
          'id': 'm-1',
          'type': 'x',
          'payload': 'not-a-map',
          'priority': 'normal',
          'status': 'pending',
          'attemptCount': 0,
          'maxAttempts': 3,
          'createdAt': '2026-01-01T00:00:00.000Z',
        }),
        throwsFormatException,
      );
    });
  });

  group('MutationStorage helpers', () {
    test('encodeEntries and decodeEntries round-trip lists', () {
      final entries = [
        MutationEntry(
          id: '1',
          type: 'a',
          payload: const {'v': 1},
          createdAt: DateTime.utc(2026, 1, 1),
        ),
        MutationEntry(
          id: '2',
          type: 'b',
          payload: const {'v': 2},
          priority: MutationPriority.critical,
          createdAt: DateTime.utc(2026, 1, 2),
        ),
      ];

      final encoded = encodeEntries(entries);
      final decoded = decodeEntries(encoded);
      expect(decoded, equals(entries));
    });

    test('decodeEntries rejects non-array JSON and non-object items', () {
      expect(() => decodeEntries('{}'), throwsFormatException);
      expect(() => decodeEntries('[1, 2, 3]'), throwsFormatException);
    });

    test('InMemoryMutationStorage saves, loads, and clears JSON snapshots',
        () async {
      final storage = InMemoryMutationStorage();
      expect(await storage.load(), isEmpty);

      final entry = MutationEntry(
        id: '1',
        type: 'item.add',
        createdAt: DateTime.utc(2026, 2, 2),
      );
      await storage.save([entry]);
      expect(storage.rawJson, contains('item.add'));
      expect(await storage.load(), equals([entry]));

      await storage.clear();
      expect(await storage.load(), isEmpty);
      expect(storage.rawJson, equals('[]'));
    });
  });
}

import 'dart:math' as math;

import 'package:offline_mutation_queue/offline_mutation_queue.dart';
import 'package:test/test.dart';

void main() {
  group('RetryPolicy', () {
    test('computes exponential backoff capped at maxDelay', () {
      const policy = RetryPolicy(
        baseDelay: Duration(seconds: 1),
        maxDelay: Duration(seconds: 10),
        backoffMultiplier: 2,
      );

      expect(policy.delayForAttempt(1), equals(const Duration(seconds: 1)));
      expect(policy.delayForAttempt(2), equals(const Duration(seconds: 2)));
      expect(policy.delayForAttempt(3), equals(const Duration(seconds: 4)));
      expect(policy.delayForAttempt(4), equals(const Duration(seconds: 8)));
      expect(policy.delayForAttempt(5), equals(const Duration(seconds: 10)));
      expect(policy.delayForAttempt(50), equals(const Duration(seconds: 10)));
    });

    test('handles extreme attempt counts without overflow', () {
      const policy = RetryPolicy(
        baseDelay: Duration(milliseconds: 500),
        maxDelay: Duration(minutes: 2),
        backoffMultiplier: 3,
      );

      expect(policy.delayForAttempt(10000), equals(const Duration(minutes: 2)));
    });

    test('applies deterministic seeded jitter within configured bounds', () {
      const policy = RetryPolicy(
        baseDelay: Duration(seconds: 10),
        maxDelay: Duration(seconds: 60),
        jitterRatio: 0.25,
        jitterSeed: 12345,
      );

      final a1 = policy.delayForAttempt(1);
      final a2 = policy.delayForAttempt(1);
      expect(a1, equals(a2));
      expect(
        a1.inMilliseconds,
        inInclusiveRange(7500, 12500),
      );
      expect(
        policy.delayForAttempt(2).inMilliseconds,
        inInclusiveRange(15000, 25000),
      );
    });

    test('accepts explicit Random override', () {
      const policy = RetryPolicy(
        baseDelay: Duration(seconds: 4),
        maxDelay: Duration(seconds: 20),
        jitterRatio: 0.5,
      );

      final d1 = policy.delayForAttempt(1, random: math.Random(99));
      final d2 = policy.delayForAttempt(1, random: math.Random(99));
      expect(d1, equals(d2));
      expect(d1.inMilliseconds, inInclusiveRange(2000, 6000));
    });

    test('throws on attempt < 1', () {
      const policy = RetryPolicy();
      expect(() => policy.delayForAttempt(0), throwsArgumentError);
      expect(() => policy.delayForAttempt(-2), throwsArgumentError);
    });

    test('returns zero when baseDelay or maxDelay is zero', () {
      const zeroBase = RetryPolicy(baseDelay: Duration.zero);
      const zeroMax = RetryPolicy(maxDelay: Duration.zero);
      expect(zeroBase.delayForAttempt(1), equals(Duration.zero));
      expect(zeroMax.delayForAttempt(1), equals(Duration.zero));
    });
  });
}

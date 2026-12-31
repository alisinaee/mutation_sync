import 'dart:math' as math;

/// Exponential backoff configuration with optional deterministic jitter.
final class RetryPolicy {
  /// Creates a [RetryPolicy].
  ///
  /// - [baseDelay] is the delay after the first failed attempt (`attempt == 1`).
  /// - [maxDelay] caps the computed delay (including jitter).
  /// - [backoffMultiplier] scales the delay for each subsequent attempt.
  /// - [jitterRatio] applies symmetric uniform jitter in
  ///   `[-jitterRatio, +jitterRatio]` when non-zero (`0.0` to `1.0`).
  /// - [jitterSeed] enables deterministic, repeatable jitter for a given
  ///   attempt number.
  const RetryPolicy({
    this.baseDelay = const Duration(seconds: 1),
    this.maxDelay = const Duration(minutes: 5),
    this.backoffMultiplier = 2.0,
    this.jitterRatio = 0.0,
    this.jitterSeed,
  })  : assert(backoffMultiplier >= 1.0, 'backoffMultiplier must be >= 1.0'),
        assert(
          jitterRatio >= 0.0 && jitterRatio <= 1.0,
          'jitterRatio must be within [0.0, 1.0]',
        );

  /// Initial delay used after the first failed attempt.
  final Duration baseDelay;

  /// Upper bound on any returned retry delay.
  final Duration maxDelay;

  /// Exponential multiplier applied per attempt after the first failure.
  final double backoffMultiplier;

  /// Relative jitter range in `[0.0, 1.0]`.
  final double jitterRatio;

  /// Optional seed used for deterministic jitter calculation.
  final int? jitterSeed;

  /// Calculates the retry delay for the given 1-based [attempt] count.
  ///
  /// Passing [random] overrides [jitterSeed] for that call. When neither
  /// [random] nor [jitterSeed] is set and [jitterRatio] is non-zero, a fresh
  /// `math.Random()` instance is used.
  Duration delayForAttempt(int attempt, {math.Random? random}) {
    if (attempt < 1) {
      throw ArgumentError.value(attempt, 'attempt', 'Must be >= 1.');
    }

    final maxMicros = maxDelay.inMicroseconds;
    final baseMicros = baseDelay.inMicroseconds;
    if (maxMicros <= 0 || baseMicros <= 0) {
      return Duration.zero;
    }

    final exponent = attempt - 1;
    final rawScale = math.pow(backoffMultiplier, exponent).toDouble();
    final scaledMicros = rawScale.isFinite
        ? math.min(baseMicros * rawScale, maxMicros.toDouble())
        : maxMicros.toDouble();

    var finalMicros = scaledMicros;
    if (jitterRatio > 0.0) {
      final rng = random ??
          (jitterSeed != null
              ? math.Random(_mixSeed(jitterSeed!, attempt))
              : math.Random());
      // Uniform value in [-jitterRatio, +jitterRatio].
      final offset = (rng.nextDouble() * 2.0 - 1.0) * jitterRatio;
      finalMicros = scaledMicros * (1.0 + offset);
    }

    final clamped = finalMicros.round().clamp(0, maxMicros);
    return Duration(microseconds: clamped);
  }

  static int _mixSeed(int seed, int attempt) {
    var x = seed ^ (attempt * 0x9E3779B9);
    x = ((x >> 16) ^ x) * 0x45D9F3B;
    x = ((x >> 16) ^ x) * 0x45D9F3B;
    x = (x >> 16) ^ x;
    return x & 0x7FFFFFFF;
  }
}

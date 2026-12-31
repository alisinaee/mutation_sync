import 'dart:async';

import 'enums.dart';
import 'mutation_entry.dart';

/// Details supplied to a [ConflictResolver] when an executor reports a
/// synchronization conflict.
final class ConflictContext {
  /// Creates a [ConflictContext].
  const ConflictContext({
    required this.entry,
    required this.error,
    required this.attemptCount,
    this.serverPayload,
  });

  /// The queued mutation that triggered the conflict.
  final MutationEntry entry;

  /// Error object describing the conflict.
  final Object error;

  /// Total execution attempts performed so far (including this conflict).
  final int attemptCount;

  /// Optional remote snapshot returned by the server for comparison or merging.
  final Map<String, dynamic>? serverPayload;
}

/// Resolves a synchronization conflict by selecting a [ConflictStrategy].
typedef ConflictResolver = FutureOr<ConflictStrategy> Function(
  ConflictContext context,
);

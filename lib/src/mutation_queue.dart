import 'dart:async';

import 'conflict.dart';
import 'enums.dart';
import 'mutation_entry.dart';
import 'mutation_event.dart';
import 'mutation_result.dart';
import 'mutation_storage.dart';
import 'retry_policy.dart';

/// Invoked immediately after a new mutation is persisted to apply optimistic UI
/// or local cache updates.
typedef OptimisticCallback = FutureOr<void> Function(MutationEntry entry);

/// Invoked when a mutation fails permanently, exhausts its retry budget, or
/// resolves with [ConflictStrategy.serverWins] so local optimistic changes can
/// be reverted.
typedef RollbackCallback = FutureOr<void> Function(
  MutationEntry entry,
  Object reason,
);

/// Supplies the current time (UTC normalization is handled by the queue).
typedef Clock = DateTime Function();

/// Generates unique string identifiers for newly enqueued entries.
typedef IdGenerator = String Function();

/// Aggregated statistics returned by [MutationQueue.flush].
final class FlushSummary {
  /// Creates a [FlushSummary].
  const FlushSummary({
    required this.completed,
    required this.retried,
    required this.deadLettered,
    required this.conflicts,
    required this.skipped,
  });

  /// Number of mutations completed or resolved via `serverWins`.
  final int completed;

  /// Number of mutations scheduled for a future backoff retry.
  final int retried;

  /// Number of mutations moved to `deadLetter`.
  final int deadLettered;

  /// Number of conflict responses encountered during this flush.
  final int conflicts;

  /// Number of pending or failed entries not yet eligible due to backoff.
  final int skipped;

  @override
  String toString() => 'FlushSummary(completed: $completed, retried: $retried, '
      'deadLettered: $deadLettered, conflicts: $conflicts, skipped: $skipped)';
}

/// Durable, priority-ordered FIFO queue for offline mutations.
///
/// Entries are persisted through a [MutationStorage] implementation after every
/// state transition so queued work survives application restarts. Entries left
/// in [MutationStatus.inFlight] during an abrupt termination are automatically
/// reset to [MutationStatus.pending] on reload.
final class MutationQueue {
  /// Creates a [MutationQueue].
  ///
  /// Call [initialize] to eagerly load persisted entries, or let the first
  /// async operation initialize the queue automatically.
  MutationQueue({
    required MutationStorage storage,
    required MutationExecutor executor,
    RetryPolicy retryPolicy = const RetryPolicy(),
    ConflictStrategy defaultConflictStrategy = ConflictStrategy.manual,
    ConflictResolver? onConflict,
    OptimisticCallback? onOptimisticApply,
    RollbackCallback? onRollback,
    int defaultMaxAttempts = 5,
    Clock? clock,
    IdGenerator? idGenerator,
    bool retainCompleted = false,
  })  : assert(defaultMaxAttempts >= 1, 'defaultMaxAttempts must be >= 1'),
        _storage = storage,
        _executor = executor,
        _retryPolicy = retryPolicy,
        _defaultConflictStrategy = defaultConflictStrategy,
        _onConflict = onConflict,
        _onOptimisticApply = onOptimisticApply,
        _onRollback = onRollback,
        _defaultMaxAttempts = defaultMaxAttempts,
        _clock = clock ?? DateTime.now,
        _idGenerator = idGenerator,
        _retainCompleted = retainCompleted;

  final MutationStorage _storage;
  final MutationExecutor _executor;
  final RetryPolicy _retryPolicy;
  final ConflictStrategy _defaultConflictStrategy;
  final ConflictResolver? _onConflict;
  final OptimisticCallback? _onOptimisticApply;
  final RollbackCallback? _onRollback;
  final int _defaultMaxAttempts;
  final Clock _clock;
  final IdGenerator? _idGenerator;
  final bool _retainCompleted;

  final StreamController<MutationEvent> _eventController =
      StreamController<MutationEvent>.broadcast();

  final List<MutationEntry> _entries = <MutationEntry>[];
  final Map<String, int> _sequenceById = <String, int>{};

  int _nextSequence = 0;
  int _generatedIdCounter = 0;
  Future<void>? _initFuture;
  Future<FlushSummary>? _activeFlush;
  bool _disposed = false;

  /// Broadcast stream of lifecycle events emitted by the queue.
  Stream<MutationEvent> get events => _eventController.stream;

  /// Unmodifiable snapshot of all entries in priority FIFO order.
  List<MutationEntry> get entries =>
      List<MutationEntry>.unmodifiable(_sortedEntries());

  /// Entries currently waiting to run (`pending` or `failed`).
  List<MutationEntry> get pendingEntries => List<MutationEntry>.unmodifiable(
        _sortedEntries().where(
          (entry) =>
              entry.status == MutationStatus.pending ||
              entry.status == MutationStatus.failed,
        ),
      );

  /// Entries that reached [MutationStatus.deadLetter].
  List<MutationEntry> get deadLetterEntries => List<MutationEntry>.unmodifiable(
        _sortedEntries().where(
          (entry) => entry.status == MutationStatus.deadLetter,
        ),
      );

  /// Total number of entries currently stored in the queue.
  int get length => _entries.length;

  /// Whether the queue contains no entries.
  bool get isEmpty => _entries.isEmpty;

  /// Whether the queue contains at least one entry.
  bool get isNotEmpty => _entries.isNotEmpty;

  /// Whether a flush cycle is currently running.
  bool get isFlushing => _activeFlush != null;

  /// Whether [dispose] has been called on this queue.
  bool get isDisposed => _disposed;

  /// Loads persisted entries from [MutationStorage] and recovers any stale
  /// `inFlight` entries left behind by a previous crash.
  ///
  /// Calling this method multiple times is safe and idempotent.
  Future<void> initialize() {
    _ensureNotDisposed();
    return _initFuture ??= _loadFromStorage();
  }

  Future<void> _loadFromStorage() async {
    final loaded = await _storage.load();
    _entries.clear();
    _sequenceById.clear();
    _nextSequence = 0;

    var recovered = false;
    for (final raw in loaded) {
      final entry = raw.status == MutationStatus.inFlight
          ? raw.copyWith(status: MutationStatus.pending)
          : raw;
      if (!identical(entry, raw)) {
        recovered = true;
      }
      _entries.add(entry);
      _sequenceById[entry.id] = _nextSequence++;
    }

    if (recovered) {
      await _persist();
    }
  }

  /// Adds a mutation to the queue and persists it durably.
  ///
  /// If [idempotencyKey] is non-null and an entry with the same key already
  /// exists in the queue, no duplicate is added and the existing entry is
  /// returned with a deduplicated [MutationEnqueuedEvent].
  Future<MutationEntry> enqueue({
    required String type,
    Map<String, dynamic> payload = const <String, dynamic>{},
    String? idempotencyKey,
    MutationPriority priority = MutationPriority.normal,
    int? maxAttempts,
    String? id,
  }) async {
    _ensureNotDisposed();
    await initialize();

    if (idempotencyKey != null) {
      final existing = _findByIdempotencyKey(idempotencyKey);
      if (existing != null) {
        _emit(
          MutationEnqueuedEvent(
            entry: existing,
            deduplicated: true,
            timestamp: _now(),
          ),
        );
        return existing;
      }
    }

    final resolvedId = id ?? _generateId();
    if (_entries.any((entry) => entry.id == resolvedId)) {
      throw ArgumentError.value(
        resolvedId,
        'id',
        'An entry with this id already exists in the queue.',
      );
    }

    final now = _now();
    final entry = MutationEntry(
      id: resolvedId,
      type: type,
      payload: payload,
      idempotencyKey: idempotencyKey,
      priority: priority,
      maxAttempts: maxAttempts ?? _defaultMaxAttempts,
      createdAt: now,
    );

    _entries.add(entry);
    _sequenceById[entry.id] = _nextSequence++;
    await _persist();

    _emit(
      MutationEnqueuedEvent(
        entry: entry,
        deduplicated: false,
        timestamp: now,
      ),
    );

    if (_onOptimisticApply != null) {
      await _onOptimisticApply(entry);
      _emit(
        MutationOptimisticAppliedEvent(
          entry: entry,
          timestamp: _now(),
        ),
      );
    }

    return entry;
  }

  /// Dispatches all eligible queued mutations in priority FIFO order.
  ///
  /// Concurrent calls share the active single-flight flush cycle. Pass
  /// [ignoreBackoff] as `true` to force retrying entries whose `nextAttemptAt`
  /// timestamp is still in the future.
  Future<FlushSummary> flush({bool ignoreBackoff = false}) {
    _ensureNotDisposed();

    final current = _activeFlush;
    if (current != null) {
      return current;
    }

    final future = _startFlush(ignoreBackoff: ignoreBackoff);
    _activeFlush = future;
    return future;
  }

  Future<FlushSummary> _startFlush({required bool ignoreBackoff}) async {
    try {
      await initialize();
      return await _runFlush(ignoreBackoff: ignoreBackoff);
    } finally {
      _activeFlush = null;
    }
  }

  Future<FlushSummary> _runFlush({required bool ignoreBackoff}) async {
    var completed = 0;
    var retried = 0;
    var deadLettered = 0;
    var conflicts = 0;

    final attemptedIds = <String>{};

    while (!_disposed) {
      final now = _now();
      final next = _pickNextEligible(
        now: now,
        ignoreBackoff: ignoreBackoff,
        attemptedIds: attemptedIds,
      );
      if (next == null) {
        break;
      }

      attemptedIds.add(next.id);
      var currentEntry = next;
      var keepRetryingImmediately = true;

      while (keepRetryingImmediately && !_disposed) {
        keepRetryingImmediately = false;

        final inFlight = currentEntry.copyWith(
          status: MutationStatus.inFlight,
          attemptCount: currentEntry.attemptCount + 1,
        );
        _replaceEntry(inFlight);
        await _persist();
        _emit(MutationStartedEvent(entry: inFlight, timestamp: _now()));

        MutationResult result;
        try {
          result = await _executor(inFlight);
        } catch (error) {
          result = MutationResult.retryableFailure(error);
        }

        switch (result) {
          case MutationSuccess(:final serverPayload):
            final finished = inFlight.copyWith(
              status: MutationStatus.completed,
              clearNextAttemptAt: true,
              clearLastError: true,
            );
            _completeEntry(finished);
            await _persist();
            completed++;
            _emit(
              MutationCompletedEvent(
                entry: finished,
                serverPayload: serverPayload,
                timestamp: _now(),
              ),
            );

          case MutationRetryableFailure(:final error, :final retryAfter):
            if (inFlight.attemptCount >= inFlight.maxAttempts) {
              await _deadLetterAndRollback(inFlight, error);
              deadLettered++;
            } else {
              await _scheduleRetry(inFlight, error, retryAfter: retryAfter);
              retried++;
            }

          case MutationPermanentFailure(:final error):
            await _deadLetterAndRollback(inFlight, error);
            deadLettered++;

          case MutationConflict(:final error, :final serverPayload):
            conflicts++;
            final strategy = await _resolveConflict(
              inFlight,
              error,
              serverPayload,
            );
            _emit(
              MutationConflictEvent(
                entry: inFlight,
                error: error,
                strategy: strategy,
                serverPayload: serverPayload,
                timestamp: _now(),
              ),
            );

            switch (strategy) {
              case ConflictStrategy.clientWins:
                if (inFlight.attemptCount >= inFlight.maxAttempts) {
                  await _deadLetterAndRollback(inFlight, error);
                  deadLettered++;
                } else {
                  currentEntry = inFlight.copyWith(
                    status: MutationStatus.pending,
                    clearNextAttemptAt: true,
                    lastError: error.toString(),
                  );
                  _replaceEntry(currentEntry);
                  await _persist();
                  keepRetryingImmediately = true;
                }

              case ConflictStrategy.serverWins:
                await _invokeRollback(inFlight, error);
                final resolved = inFlight.copyWith(
                  status: MutationStatus.completed,
                  clearNextAttemptAt: true,
                  lastError: error.toString(),
                );
                _completeEntry(resolved);
                await _persist();
                completed++;
                _emit(
                  MutationCompletedEvent(
                    entry: resolved,
                    serverPayload: serverPayload,
                    timestamp: _now(),
                  ),
                );

              case ConflictStrategy.retry:
                if (inFlight.attemptCount >= inFlight.maxAttempts) {
                  await _deadLetterAndRollback(inFlight, error);
                  deadLettered++;
                } else {
                  await _scheduleRetry(inFlight, error);
                  retried++;
                }

              case ConflictStrategy.manual:
                final manualEntry = inFlight.copyWith(
                  status: MutationStatus.deadLetter,
                  clearNextAttemptAt: true,
                  lastError: error.toString(),
                );
                _replaceEntry(manualEntry);
                await _persist();
                deadLettered++;
                _emit(
                  MutationDeadLetterEvent(
                    entry: manualEntry,
                    error: error,
                    timestamp: _now(),
                  ),
                );
            }
        }
      }
    }

    final checkNow = _now();
    final skipped = _entries.where((entry) {
      if (entry.status != MutationStatus.pending &&
          entry.status != MutationStatus.failed) {
        return false;
      }
      if (attemptedIds.contains(entry.id)) {
        return false;
      }
      return !ignoreBackoff &&
          entry.nextAttemptAt != null &&
          entry.nextAttemptAt!.isAfter(checkNow);
    }).length;

    return FlushSummary(
      completed: completed,
      retried: retried,
      deadLettered: deadLettered,
      conflicts: conflicts,
      skipped: skipped,
    );
  }

  /// Resets failed (and optionally dead-lettered) entries back to
  /// [MutationStatus.pending] so they will execute on the next [flush].
  ///
  /// Returns the number of entries re-queued.
  Future<int> retryFailed({bool includeDeadLetter = true}) async {
    _ensureNotDisposed();
    await initialize();

    final retriedEntries = <MutationEntry>[];
    for (var i = 0; i < _entries.length; i++) {
      final entry = _entries[i];
      final shouldRetry = entry.status == MutationStatus.failed ||
          (includeDeadLetter && entry.status == MutationStatus.deadLetter);
      if (!shouldRetry) continue;

      final reset = entry.copyWith(
        status: MutationStatus.pending,
        attemptCount: 0,
        clearNextAttemptAt: true,
        clearLastError: true,
      );
      _entries[i] = reset;
      retriedEntries.add(reset);
    }

    if (retriedEntries.isNotEmpty) {
      await _persist();
      final now = _now();
      for (final entry in retriedEntries) {
        _emit(MutationRetriedEvent(entry: entry, timestamp: now));
      }
    }

    return retriedEntries.length;
  }

  /// Removes the entry with the given [id] from the queue and persists the
  /// change. Returns `true` if an entry was removed.
  Future<bool> remove(String id) async {
    _ensureNotDisposed();
    await initialize();

    final index = _entries.indexWhere((entry) => entry.id == id);
    if (index == -1) return false;

    final removed = _entries.removeAt(index);
    _sequenceById.remove(id);
    await _persist();
    _emit(MutationRemovedEvent(entry: removed, timestamp: _now()));
    return true;
  }

  /// Deletes all entries from memory and persistent storage.
  Future<void> clear() async {
    _ensureNotDisposed();
    await initialize();

    final count = _entries.length;
    _entries.clear();
    _sequenceById.clear();
    await _storage.clear();
    _emit(MutationClearedEvent(clearedCount: count, timestamp: _now()));
  }

  /// Releases resources and closes the [events] broadcast stream.
  ///
  /// Calling [dispose] more than once is a safe no-op.
  Future<void> dispose() async {
    if (_disposed) return;
    _disposed = true;
    await _eventController.close();
  }

  Future<ConflictStrategy> _resolveConflict(
    MutationEntry entry,
    Object error,
    Map<String, dynamic>? serverPayload,
  ) async {
    final resolver = _onConflict;
    if (resolver == null) return _defaultConflictStrategy;
    return await resolver(
      ConflictContext(
        entry: entry,
        error: error,
        attemptCount: entry.attemptCount,
        serverPayload: serverPayload,
      ),
    );
  }

  Future<void> _scheduleRetry(
    MutationEntry entry,
    Object error, {
    Duration? retryAfter,
  }) async {
    final delay =
        retryAfter ?? _retryPolicy.delayForAttempt(entry.attemptCount);
    final nextAttemptAt = _now().add(delay);
    final updated = entry.copyWith(
      status: MutationStatus.failed,
      nextAttemptAt: nextAttemptAt,
      lastError: error.toString(),
    );
    _replaceEntry(updated);
    await _persist();
    _emit(
      MutationFailedEvent(
        entry: updated,
        error: error,
        nextAttemptAt: nextAttemptAt,
        willRetry: true,
        timestamp: _now(),
      ),
    );
  }

  Future<void> _deadLetterAndRollback(MutationEntry entry, Object error) async {
    final updated = entry.copyWith(
      status: MutationStatus.deadLetter,
      clearNextAttemptAt: true,
      lastError: error.toString(),
    );
    _replaceEntry(updated);
    await _persist();
    await _invokeRollback(updated, error);
    _emit(
      MutationDeadLetterEvent(
        entry: updated,
        error: error,
        timestamp: _now(),
      ),
    );
  }

  Future<void> _invokeRollback(MutationEntry entry, Object reason) async {
    final callback = _onRollback;
    if (callback == null) return;
    await callback(entry, reason);
    _emit(
      MutationRolledBackEvent(
        entry: entry,
        reason: reason,
        timestamp: _now(),
      ),
    );
  }

  void _completeEntry(MutationEntry entry) {
    if (_retainCompleted) {
      _replaceEntry(entry);
    } else {
      _entries.removeWhere((item) => item.id == entry.id);
      _sequenceById.remove(entry.id);
    }
  }

  void _replaceEntry(MutationEntry entry) {
    final index = _entries.indexWhere((item) => item.id == entry.id);
    if (index != -1) {
      _entries[index] = entry;
    }
  }

  MutationEntry? _findByIdempotencyKey(String key) {
    for (final entry in _entries) {
      if (entry.idempotencyKey == key) return entry;
    }
    return null;
  }

  MutationEntry? _pickNextEligible({
    required DateTime now,
    required bool ignoreBackoff,
    required Set<String> attemptedIds,
  }) {
    for (final entry in _sortedEntries()) {
      if (attemptedIds.contains(entry.id)) continue;
      if (entry.status != MutationStatus.pending &&
          entry.status != MutationStatus.failed) {
        continue;
      }
      if (!ignoreBackoff &&
          entry.nextAttemptAt != null &&
          entry.nextAttemptAt!.isAfter(now)) {
        continue;
      }
      return entry;
    }
    return null;
  }

  List<MutationEntry> _sortedEntries() {
    final sorted = List<MutationEntry>.of(_entries);
    sorted.sort((a, b) {
      final priorityCompare = b.priority.index.compareTo(a.priority.index);
      if (priorityCompare != 0) return priorityCompare;

      final timeCompare = a.createdAt.compareTo(b.createdAt);
      if (timeCompare != 0) return timeCompare;

      final seqA = _sequenceById[a.id] ?? 0;
      final seqB = _sequenceById[b.id] ?? 0;
      return seqA.compareTo(seqB);
    });
    return sorted;
  }

  Future<void> _persist() => _storage.save(_sortedEntries());

  DateTime _now() => _clock().toUtc();

  String _generateId() {
    if (_idGenerator != null) return _idGenerator();
    _generatedIdCounter++;
    return 'mut_${_now().microsecondsSinceEpoch}_$_generatedIdCounter';
  }

  void _emit(MutationEvent event) {
    if (!_disposed && !_eventController.isClosed) {
      _eventController.add(event);
    }
  }

  void _ensureNotDisposed() {
    if (_disposed) {
      throw StateError('MutationQueue has been disposed.');
    }
  }
}

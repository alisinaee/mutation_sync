import 'dart:async';

import 'conflict.dart';
import 'enums.dart';
import 'json_utils.dart';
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

  /// Number of entries still waiting that this flush did not try: not yet due,
  /// held behind their `orderingKey`, or not reached because of a pause.
  final int skipped;

  @override
  String toString() => 'FlushSummary(completed: $completed, retried: $retried, '
      'deadLettered: $deadLettered, conflicts: $conflicts, skipped: $skipped)';
}

/// A stored queue of writes that are sent when you call [flush].
///
/// Entries are saved through a [MutationStorage] after every change of state,
/// so queued work survives a restart. Saves run one at a time. Entries found
/// [MutationStatus.inFlight] on load are reset to [MutationStatus.pending] and
/// sent again, so your server has to honour an idempotency key.
///
/// Entries run by priority, then in the order they were added. Entries with the
/// same `orderingKey` run only in the order they were added: each one waits
/// until the one before it has completed or was removed.
///
/// The queue has no timers and does not watch the network. Call [flush] again
/// when a retry is due or the connection returns.
///
/// Use one queue for one storage.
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

  /// All entries, in the order they were added.
  final List<MutationEntry> _entries = <MutationEntry>[];

  /// Entries whose `enqueue` is still saving or applying. They are not sent yet.
  final Map<String, Future<void>> _adding = <String, Future<void>>{};

  /// Entries already tried by the running flush.
  final Set<String> _attempted = <String>{};

  int _generatedIdCounter = 0;
  Future<void>? _initFuture;
  Future<void> _writes = Future<void>.value();
  Future<FlushSummary>? _activeFlush;
  Future<void>? _disposeFuture;
  bool _ignoreBackoff = false;
  bool _paused = false;
  bool _disposed = false;

  /// Broadcast stream of lifecycle events emitted by the queue.
  Stream<MutationEvent> get events => _eventController.stream;

  /// Unmodifiable snapshot of all entries by priority, then by age.
  ///
  /// Empty until [initialize] (or any other async call) has loaded the storage.
  List<MutationEntry> get entries => List<MutationEntry>.unmodifiable(_sortedEntries());

  /// Entries currently waiting to run (`pending` or `failed`).
  List<MutationEntry> get pendingEntries => List<MutationEntry>.unmodifiable(
        _sortedEntries().where(
          (entry) =>
              entry.status == MutationStatus.pending || entry.status == MutationStatus.failed,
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

  /// Whether [pause] was called and [resume] was not.
  bool get isPaused => _paused;

  /// Whether a flush cycle is currently running.
  bool get isFlushing => _activeFlush != null;

  /// Whether [dispose] has been called on this queue.
  bool get isDisposed => _disposed;

  /// Loads persisted entries from [MutationStorage] and resets entries left
  /// `inFlight` by a crash.
  ///
  /// Safe to call more than once. If loading fails, the error is thrown and the
  /// next call tries again.
  Future<void> initialize() {
    _ensureNotDisposed();
    return _ensureLoaded();
  }

  Future<void> _ensureLoaded() =>
      _initFuture ??= _loadFromStorage().onError<Object>((error, stackTrace) {
        _initFuture = null;
        Error.throwWithStackTrace(error, stackTrace);
      });

  Future<void> _loadFromStorage() async {
    final loaded = await _storage.load();
    _entries.clear();

    var recovered = false;
    for (final entry in loaded) {
      if (entry.status == MutationStatus.inFlight) {
        recovered = true;
        _entries.add(entry.copyWith(status: MutationStatus.pending));
      } else {
        _entries.add(entry);
      }
    }

    if (recovered) {
      await _persist();
    }
  }

  /// Adds a mutation to the queue. The returned future completes after the
  /// entry is saved and `onOptimisticApply` has run. Until then it is not sent.
  ///
  /// If the save fails, the error is thrown and nothing is queued.
  ///
  /// Give writes that depend on each other (create, then update, of one item)
  /// the same [orderingKey]. A later one is held while an earlier one waits for
  /// a retry, runs, or is a dead letter. Other keys are not held.
  ///
  /// If [idempotencyKey] is not null and an entry with the same key is still in
  /// the queue (waiting, running, dead letter, or kept by `retainCompleted`),
  /// that entry is returned and the new type and payload are ignored. A
  /// completed entry is removed by default, and its key can then be used again.
  Future<MutationEntry> enqueue({
    required String type,
    Map<String, dynamic> payload = const <String, dynamic>{},
    String? idempotencyKey,
    String? orderingKey,
    MutationPriority priority = MutationPriority.normal,
    int? maxAttempts,
    String? id,
  }) async {
    _ensureNotDisposed();
    // Copy now: the caller may reuse the map before the storage is loaded.
    final copy = deepCopyJsonMap(payload);
    await _ensureLoaded();

    while (idempotencyKey != null) {
      final existing = _findByIdempotencyKey(idempotencyKey);
      if (existing == null) break;
      final adding = _adding[existing.id];
      if (adding != null && !_insideCallback) {
        // Its save may still fail, so look again afterwards.
        await adding;
        continue;
      }
      _emit(
        MutationEnqueuedEvent(
          entry: existing,
          deduplicated: true,
          timestamp: _now(),
        ),
      );
      return existing;
    }

    final attempts = maxAttempts ?? _defaultMaxAttempts;
    if (type.isEmpty) throw ArgumentError.value(type, 'type', 'Must not be empty.');
    if (id != null && id.isEmpty) throw ArgumentError.value(id, 'id', 'Must not be empty.');
    if (attempts < 1) throw ArgumentError.value(attempts, 'maxAttempts', 'Must be >= 1.');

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
      payload: copy,
      idempotencyKey: idempotencyKey,
      orderingKey: orderingKey,
      priority: priority,
      maxAttempts: attempts,
      createdAt: now,
    );

    final done = Completer<void>();
    _adding[entry.id] = done.future;
    _entries.add(entry);
    try {
      await _persist(onError: () => _entries.removeWhere((item) => identical(item, entry)));

      _emit(
        MutationEnqueuedEvent(
          entry: entry,
          deduplicated: false,
          timestamp: now,
        ),
      );

      final apply = _onOptimisticApply;
      if (apply != null && await _runCallback(entry, () => apply(entry))) {
        _emit(
          MutationOptimisticAppliedEvent(entry: entry, timestamp: _now()),
        );
      }
    } finally {
      _adding.remove(entry.id)?.ignore();
      done.complete();
    }

    return entry;
  }

  /// Sends every entry that is due, one at a time.
  ///
  /// A call made while a flush is running joins it. Passing [ignoreBackoff] as
  /// `true` also sends entries whose `nextAttemptAt` is in the future. It never
  /// breaks the order of an `orderingKey`, and it does nothing while paused.
  ///
  /// Throws if the storage throws. Called from inside the executor or a
  /// callback, it returns an empty summary at once and does not wait.
  Future<FlushSummary> flush({bool ignoreBackoff = false}) {
    _ensureNotDisposed();

    _ignoreBackoff = _ignoreBackoff || ignoreBackoff;
    final flushing = _activeFlush ??= _runFlush();
    if (!_insideCallback) return flushing;

    // Waiting here would wait for ourselves.
    flushing.ignore();
    return Future<FlushSummary>.value(
      const FlushSummary(
        completed: 0,
        retried: 0,
        deadLettered: 0,
        conflicts: 0,
        skipped: 0,
      ),
    );
  }

  /// Stops sending. A request that is already running finishes. [enqueue] still
  /// stores new writes. The paused state is not saved across restarts.
  void pause() {
    _ensureNotDisposed();
    _paused = true;
  }

  /// Ends a [pause] and runs a [flush].
  Future<FlushSummary> resume({bool ignoreBackoff = false}) {
    _ensureNotDisposed();
    _paused = false;
    return flush(ignoreBackoff: ignoreBackoff);
  }

  Future<FlushSummary> _runFlush() async {
    // Let `_activeFlush` be set before anything below can end the flush.
    await null;
    var completed = 0;
    var retried = 0;
    var deadLettered = 0;
    var conflicts = 0;

    try {
      await _ensureLoaded();

      while (!_disposed && !_paused) {
        final next = _pickNextEligible(_now());
        if (next == null) {
          break;
        }
        final adding = _adding[next.id];
        if (adding != null) {
          await adding;
          continue;
        }

        _attempted.add(next.id);
        var currentEntry = next;
        var keepRetryingImmediately = true;

        while (keepRetryingImmediately && !_disposed && !_paused) {
          keepRetryingImmediately = false;
          // The conflict resolver may have removed it.
          if (!_entries.any((e) => e.id == currentEntry.id)) break;

          final inFlight = currentEntry.copyWith(
            status: MutationStatus.inFlight,
            attemptCount: currentEntry.attemptCount + 1,
            lastAttemptAt: _now(),
          );
          _replaceEntry(inFlight);
          final before = currentEntry;
          await _persist(
            onError: () {
              // Not sent: put it back so a later flush can try.
              final index = _entries.indexWhere((e) => identical(e, inFlight));
              if (index != -1) _entries[index] = before;
            },
          );
          _emit(MutationStartedEvent(entry: inFlight, timestamp: _now()));

          MutationResult result;
          try {
            result = await _inCallback(() => _executor(inFlight));
          } catch (error) {
            result = MutationResult.retryableFailure(error);
          }

          // Removed or cleared while it ran: never bring it back.
          if (result is! MutationSuccess && !_entries.any((e) => identical(e, inFlight))) {
            break;
          }

          switch (result) {
            case MutationSuccess(:final serverPayload):
              final finished = inFlight.copyWith(
                status: MutationStatus.completed,
                clearNextAttemptAt: true,
                clearLastError: true,
              );
              _completeEntry(finished);
              try {
                await _persist();
              } finally {
                _emit(
                  MutationCompletedEvent(
                    entry: finished,
                    serverPayload: serverPayload,
                    timestamp: _now(),
                  ),
                );
              }
              completed++;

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
                  try {
                    await _persist();
                  } finally {
                    _emit(
                      MutationCompletedEvent(
                        entry: resolved,
                        serverPayload: serverPayload,
                        timestamp: _now(),
                      ),
                    );
                  }
                  completed++;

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
                  try {
                    await _persist();
                  } finally {
                    _emit(
                      MutationDeadLetterEvent(
                        entry: manualEntry,
                        error: error,
                        timestamp: _now(),
                      ),
                    );
                  }
                  deadLettered++;
              }
          }
        }
      }

      return FlushSummary(
        completed: completed,
        retried: retried,
        deadLettered: deadLettered,
        conflicts: conflicts,
        skipped: _entries.where((e) => _isWaiting(e) && !_attempted.contains(e.id)).length,
      );
    } finally {
      // Synchronous with the end of the loop, so no later call joins a flush
      // that will not send anything more.
      _activeFlush = null;
      _ignoreBackoff = false;
      _attempted.clear();
    }
  }

  static bool _isWaiting(MutationEntry entry) =>
      entry.status == MutationStatus.pending || entry.status == MutationStatus.failed;

  /// Resets failed (and optionally dead-lettered) entries back to
  /// [MutationStatus.pending] with a fresh attempt count, so they run on the
  /// next [flush].
  ///
  /// `onOptimisticApply` is not called again: if the entry was rolled back,
  /// apply your local change yourself (listen for [MutationRetriedEvent]).
  ///
  /// Returns the number of entries re-queued.
  Future<int> retryFailed({bool includeDeadLetter = true}) async {
    _ensureNotDisposed();
    await _ensureLoaded();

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
      _attempted.remove(reset.id);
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
  ///
  /// Removing an entry releases the later entries of its `orderingKey`. A
  /// request that is already running is not cancelled. `onRollback` is not
  /// called.
  Future<bool> remove(String id) async {
    _ensureNotDisposed();
    await _ensureLoaded();

    final index = _entries.indexWhere((entry) => entry.id == id);
    if (index == -1) return false;

    final removed = _entries.removeAt(index);
    await _persist();
    _emit(MutationRemovedEvent(entry: removed, timestamp: _now()));
    return true;
  }

  /// Deletes all entries from memory and persistent storage.
  Future<void> clear() async {
    _ensureNotDisposed();
    await _ensureLoaded();

    final count = _entries.length;
    _entries.clear();
    await _write(_storage.clear);
    _emit(MutationClearedEvent(clearedCount: count, timestamp: _now()));
  }

  /// Stops the queue and closes the [events] stream.
  ///
  /// The future completes after the running request has finished and its result
  /// is saved, so you can then open a new queue on the same storage. Nothing new
  /// is sent. Give your requests a timeout: this waits for them. Called from
  /// inside the executor or a callback, it does not wait.
  ///
  /// Calling [dispose] more than once is safe.
  Future<void> dispose() {
    _disposed = true;
    final closing = _disposeFuture ??= _shutDown();
    if (!_insideCallback) return closing;
    closing.ignore();
    return Future<void>.value();
  }

  Future<void> _shutDown() async {
    // Errors were already given to the caller that caused them.
    await _initFuture?.then<void>((_) {}, onError: (Object _) {});
    await Future.wait(_adding.values.toList());
    await _activeFlush?.then<void>((_) {}, onError: (Object _) {});
    await _writes;
    await _eventController.close();
  }

  bool get _insideCallback {
    final call = Zone.current[this];
    return call is _Call && !call.done;
  }

  /// Runs user code in a zone that [flush] and [dispose] can recognise while it
  /// runs. Timers it leaves behind are not inside any more once it returns.
  Future<T> _inCallback<T>(FutureOr<T> Function() body) async {
    final call = _Call();
    try {
      return await runZoned(() async => body(), zoneValues: <Object?, Object?>{this: call});
    } finally {
      call.done = true;
    }
  }

  /// Runs a callback. An error is reported as an event, not thrown.
  Future<bool> _runCallback(MutationEntry entry, FutureOr<void> Function() body) async {
    try {
      await _inCallback(body);
      return true;
    } catch (error, stackTrace) {
      _reportCallbackError(entry, error, stackTrace);
      return false;
    }
  }

  void _reportCallbackError(MutationEntry entry, Object error, StackTrace stackTrace) {
    _emit(
      MutationCallbackErrorEvent(
        entry: entry,
        error: error,
        stackTrace: stackTrace,
        timestamp: _now(),
      ),
    );
  }

  Future<ConflictStrategy> _resolveConflict(
    MutationEntry entry,
    Object error,
    Map<String, dynamic>? serverPayload,
  ) async {
    final resolver = _onConflict;
    if (resolver == null) return _defaultConflictStrategy;
    try {
      return await _inCallback(
        () => resolver(
          ConflictContext(
            entry: entry,
            error: error,
            attemptCount: entry.attemptCount,
            serverPayload: serverPayload,
          ),
        ),
      );
    } catch (resolverError, stackTrace) {
      _reportCallbackError(entry, resolverError, stackTrace);
      // Keeps the write and the local change for you to look at.
      return ConflictStrategy.manual;
    }
  }

  Future<void> _scheduleRetry(
    MutationEntry entry,
    Object error, {
    Duration? retryAfter,
  }) async {
    final delay = retryAfter ?? _retryPolicy.delayForAttempt(entry.attemptCount);
    final nextAttemptAt = _now().add(delay);
    final updated = entry.copyWith(
      status: MutationStatus.failed,
      nextAttemptAt: nextAttemptAt,
      lastError: error.toString(),
    );
    _replaceEntry(updated);
    try {
      await _persist();
    } finally {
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
  }

  Future<void> _deadLetterAndRollback(MutationEntry entry, Object error) async {
    final updated = entry.copyWith(
      status: MutationStatus.deadLetter,
      clearNextAttemptAt: true,
      lastError: error.toString(),
    );
    _replaceEntry(updated);
    try {
      await _persist();
    } finally {
      await _invokeRollback(updated, error);
      _emit(
        MutationDeadLetterEvent(
          entry: updated,
          error: error,
          timestamp: _now(),
        ),
      );
    }
  }

  Future<void> _invokeRollback(MutationEntry entry, Object reason) async {
    final callback = _onRollback;
    if (callback == null) return;
    if (!await _runCallback(entry, () => callback(entry, reason))) return;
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

  MutationEntry? _pickNextEligible(DateTime now) {
    // The oldest unfinished entry of each ordering key. Only it may run.
    final heads = <String, MutationEntry>{};
    for (final entry in _entries) {
      final key = entry.orderingKey;
      if (key != null && entry.status != MutationStatus.completed) {
        heads.putIfAbsent(key, () => entry);
      }
    }

    for (final entry in _sortedEntries()) {
      if (_attempted.contains(entry.id) || !_isWaiting(entry)) continue;
      final key = entry.orderingKey;
      if (key != null && !identical(heads[key], entry)) continue;
      if (_ignoreBackoff || _isDue(entry, now)) return entry;
    }
    return null;
  }

  bool _isDue(MutationEntry entry, DateTime now) {
    final next = entry.nextAttemptAt;
    if (next == null || !next.isAfter(now)) return true;
    // The device clock went back: do not wait for it to catch up.
    final last = entry.lastAttemptAt;
    return last != null && now.isBefore(last);
  }

  /// By priority, then by the order of adding. The device clock plays no part.
  List<MutationEntry> _sortedEntries() => <MutationEntry>[
        for (final priority in MutationPriority.values.reversed)
          ..._entries.where((entry) => entry.priority == priority),
      ];

  /// Saves the list. [onError] undoes a change before the next save can see it.
  Future<void> _persist({void Function()? onError}) => _write(() async {
        try {
          await _storage.save(List<MutationEntry>.of(_entries));
        } catch (_) {
          onError?.call();
          rethrow;
        }
      });

  /// Runs storage writes one at a time. Each save takes the list as it is when
  /// it starts, so an older list never lands after a newer one.
  Future<void> _write(Future<void> Function() action) {
    final result = _writes.then((_) => action());
    // A failed write must not block the next one.
    _writes = result.then<void>((_) {}, onError: (Object _) {});
    return result;
  }

  DateTime _now() => _clock().toUtc();

  String _generateId() {
    if (_idGenerator != null) return _idGenerator();
    _generatedIdCounter++;
    return 'mut_${_now().microsecondsSinceEpoch}_$_generatedIdCounter';
  }

  void _emit(MutationEvent event) {
    if (!_eventController.isClosed) {
      _eventController.add(event);
    }
  }

  void _ensureNotDisposed() {
    if (_disposed) {
      throw StateError('MutationQueue has been disposed.');
    }
  }
}

/// Marks the zone of a running executor or callback.
class _Call {
  bool done = false;
}

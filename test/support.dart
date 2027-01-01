import 'dart:async';

import 'package:mutation_sync/mutation_sync.dart';

/// In-memory storage whose saves and loads can be held back or made to fail.
class TestStorage implements MutationStorage {
  final InMemoryMutationStorage _inner = InMemoryMutationStorage();
  Completer<void>? _gate;
  int failSaves = 0;
  int failLoads = 0;

  Completer<void> holdNextSave() => _gate = Completer<void>();

  @override
  Future<List<MutationEntry>> load() async {
    if (failLoads > 0) {
      failLoads--;
      throw StateError('load failed');
    }
    return _inner.load();
  }

  @override
  Future<void> save(List<MutationEntry> entries) async {
    final snapshot = List<MutationEntry>.of(entries);
    final gate = _gate;
    _gate = null;
    if (gate != null) await gate.future;
    if (failSaves > 0) {
      failSaves--;
      throw StateError('disk full');
    }
    await _inner.save(snapshot);
  }

  @override
  Future<void> clear() => _inner.clear();
}

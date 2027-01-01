import 'dart:convert';

import 'mutation_entry.dart';

/// Encodes a list of [MutationEntry] records into a JSON array string.
String encodeEntries(List<MutationEntry> entries) {
  return jsonEncode(<Map<String, dynamic>>[
    for (final entry in entries) entry.toJson(),
  ]);
}

/// Decodes a JSON array string produced by [encodeEntries] into a list of
/// [MutationEntry] records.
///
/// Throws a [FormatException] if [source] is not a JSON array of objects or if
/// any entry fails validation.
List<MutationEntry> decodeEntries(String source) {
  final decoded = jsonDecode(source);
  if (decoded is! List<Object?>) {
    throw const FormatException('Expected a JSON array of mutation entries.');
  }
  return <MutationEntry>[
    for (final item in decoded)
      if (item is Map<Object?, Object?>)
        MutationEntry.fromJson(<String, dynamic>{
          for (final entry in item.entries) entry.key.toString(): entry.value,
        })
      else
        throw const FormatException(
          'Each item in the mutation array must be a JSON object.',
        ),
  ];
}

/// Persistence contract used by `MutationQueue` to survive restarts.
///
/// [load] must return the entries in the order [save] received them: that is the
/// order they are sent in. The queue calls [save] and [clear] one at a time. A
/// [save] must replace the whole list at once, so that a crash during it leaves
/// the old list or the new one.
abstract interface class MutationStorage {
  /// Loads all persisted mutation entries, in the saved order.
  Future<List<MutationEntry>> load();

  /// Replaces the persisted snapshot with [entries].
  Future<void> save(List<MutationEntry> entries);

  /// Removes all persisted entries.
  Future<void> clear();
}

/// JSON-backed in-memory [MutationStorage] implementation.
///
/// Internally serializes snapshots using [encodeEntries] and [decodeEntries]
/// so reads and writes behave identically to disk- or database-backed stores.
final class InMemoryMutationStorage implements MutationStorage {
  /// Creates an empty [InMemoryMutationStorage].
  InMemoryMutationStorage();

  String _snapshot = '[]';

  /// Raw JSON string representing the currently persisted queue state.
  String get rawJson => _snapshot;

  @override
  Future<List<MutationEntry>> load() async => decodeEntries(_snapshot);

  @override
  Future<void> save(List<MutationEntry> entries) async {
    _snapshot = encodeEntries(entries);
  }

  @override
  Future<void> clear() async {
    _snapshot = '[]';
  }
}

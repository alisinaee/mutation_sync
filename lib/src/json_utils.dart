/// Creates a deep copy of a JSON-compatible value so external mutations cannot
/// alter queued entry state.
Object? deepCopyJsonValue(Object? value) {
  if (value is Map<Object?, Object?>) {
    return <String, dynamic>{
      for (final entry in value.entries) entry.key.toString(): deepCopyJsonValue(entry.value),
    };
  }
  if (value is List<Object?>) {
    return <dynamic>[
      for (final item in value) deepCopyJsonValue(item),
    ];
  }
  return value;
}

/// Creates a deep copy of a JSON-compatible map.
Map<String, dynamic> deepCopyJsonMap(Map<String, dynamic> map) {
  return <String, dynamic>{
    for (final entry in map.entries) entry.key: deepCopyJsonValue(entry.value),
  };
}

/// Copies a JSON map into one that cannot be changed at any depth.
Map<String, dynamic> freezeJsonMap(Map<String, dynamic> map) =>
    Map<String, dynamic>.unmodifiable(<String, dynamic>{
      for (final entry in map.entries) entry.key: _freeze(entry.value),
    });

Object? _freeze(Object? value) {
  if (value is Map<Object?, Object?>) {
    return freezeJsonMap(<String, dynamic>{
      for (final entry in value.entries) entry.key.toString(): entry.value,
    });
  }
  if (value is List<Object?>) {
    return List<dynamic>.unmodifiable(value.map(_freeze));
  }
  return value;
}

/// Deep equality check for JSON-compatible values.
bool jsonValuesEqual(Object? a, Object? b) {
  if (identical(a, b)) return true;
  if (a is Map<Object?, Object?> && b is Map<Object?, Object?>) {
    if (a.length != b.length) return false;
    for (final entry in a.entries) {
      if (!b.containsKey(entry.key)) return false;
      if (!jsonValuesEqual(entry.value, b[entry.key])) return false;
    }
    return true;
  }
  if (a is List<Object?> && b is List<Object?>) {
    if (a.length != b.length) return false;
    for (var i = 0; i < a.length; i++) {
      if (!jsonValuesEqual(a[i], b[i])) return false;
    }
    return true;
  }
  return a == b;
}

/// Recursive hash code for JSON-compatible values.
int jsonValueHash(Object? value) {
  if (value is Map<Object?, Object?>) {
    final entries = value.entries.map((e) => Object.hash(e.key, jsonValueHash(e.value))).toList()
      ..sort();
    return Object.hashAll(entries);
  }
  if (value is List<Object?>) {
    return Object.hashAll(value.map(jsonValueHash));
  }
  return value.hashCode;
}

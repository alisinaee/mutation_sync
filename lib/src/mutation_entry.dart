import 'enums.dart';
import 'json_utils.dart';

/// Immutable record representing a single queued offline mutation.
final class MutationEntry {
  /// Creates a new [MutationEntry].
  ///
  /// The [payload] is deep-copied defensively so later edits to the caller's
  /// map do not mutate queued state. Timestamps are normalized to UTC.
  MutationEntry({
    required this.id,
    required this.type,
    Map<String, dynamic> payload = const <String, dynamic>{},
    this.idempotencyKey,
    this.orderingKey,
    this.priority = MutationPriority.normal,
    this.status = MutationStatus.pending,
    this.attemptCount = 0,
    this.maxAttempts = 5,
    required DateTime createdAt,
    DateTime? nextAttemptAt,
    DateTime? lastAttemptAt,
    this.lastError,
  })  : assert(id.isNotEmpty, 'id must not be empty'),
        assert(type.isNotEmpty, 'type must not be empty'),
        assert(attemptCount >= 0, 'attemptCount must be >= 0'),
        assert(maxAttempts >= 1, 'maxAttempts must be >= 1'),
        payload = freezeJsonMap(payload),
        createdAt = createdAt.toUtc(),
        nextAttemptAt = nextAttemptAt?.toUtc(),
        lastAttemptAt = lastAttemptAt?.toUtc();

  /// Reads a [MutationEntry] from a JSON map produced by [toJson].
  ///
  /// Throws a [FormatException] for a missing or bad field.
  factory MutationEntry.fromJson(Map<String, dynamic> json) {
    final Object? rawPayload = json['payload'];
    if (rawPayload is! Map<Object?, Object?>?) {
      throw const FormatException('MutationEntry.payload must be a JSON map.');
    }

    final payloadMap = rawPayload == null
        ? const <String, dynamic>{}
        : <String, dynamic>{
            for (final entry in rawPayload.entries) entry.key.toString(): entry.value,
          };

    final statusName = _readRequiredString(json, 'status');
    final priorityName = _readRequiredString(json, 'priority');

    final Object? nextAttemptRaw = json['nextAttemptAt'];
    if (nextAttemptRaw is! String?) {
      throw const FormatException(
        'MutationEntry.nextAttemptAt must be an ISO-8601 string or null.',
      );
    }

    final Object? idempotencyRaw = json['idempotencyKey'];
    if (idempotencyRaw is! String?) {
      throw const FormatException(
        'MutationEntry.idempotencyKey must be a string or null.',
      );
    }

    final Object? lastErrorRaw = json['lastError'];
    if (lastErrorRaw is! String?) {
      throw const FormatException(
        'MutationEntry.lastError must be a string or null.',
      );
    }

    final Object? orderingRaw = json['orderingKey'];
    if (orderingRaw is! String?) {
      throw const FormatException(
        'MutationEntry.orderingKey must be a string or null.',
      );
    }

    final Object? lastAttemptRaw = json['lastAttemptAt'];
    if (lastAttemptRaw is! String?) {
      throw const FormatException(
        'MutationEntry.lastAttemptAt must be an ISO-8601 string or null.',
      );
    }

    final id = _readRequiredString(json, 'id');
    final type = _readRequiredString(json, 'type');
    final attemptCount = _readRequiredInt(json, 'attemptCount');
    final maxAttempts = _readRequiredInt(json, 'maxAttempts');
    if (id.isEmpty || type.isEmpty || attemptCount < 0 || maxAttempts < 1) {
      throw const FormatException('MutationEntry has an empty id or type, or a bad count.');
    }
    final priority = MutationPriority.values.asNameMap()[priorityName];
    final status = MutationStatus.values.asNameMap()[statusName];
    if (priority == null || status == null) {
      throw FormatException('Unknown priority "$priorityName" or status "$statusName".');
    }

    return MutationEntry(
      id: id,
      type: type,
      payload: payloadMap,
      idempotencyKey: idempotencyRaw,
      orderingKey: orderingRaw,
      priority: priority,
      status: status,
      attemptCount: attemptCount,
      maxAttempts: maxAttempts,
      createdAt: DateTime.parse(_readRequiredString(json, 'createdAt')).toUtc(),
      nextAttemptAt: nextAttemptRaw == null ? null : DateTime.parse(nextAttemptRaw).toUtc(),
      lastAttemptAt: lastAttemptRaw == null ? null : DateTime.parse(lastAttemptRaw).toUtc(),
      lastError: lastErrorRaw,
    );
  }

  /// Unique identifier for this mutation entry.
  final String id;

  /// Application-defined operation name (for example `todo.create`).
  final String type;

  /// JSON-compatible payload for the operation. Read only, also when nested.
  final Map<String, dynamic> payload;

  /// Optional key that stops the same write from being queued twice. Send it to
  /// your server so it can ignore a repeat.
  final String? idempotencyKey;

  /// Entries with the same key run one after another, in the order added.
  final String? orderingKey;

  /// Dispatch priority relative to other queued mutations.
  final MutationPriority priority;

  /// Current lifecycle state of this entry.
  final MutationStatus status;

  /// Number of execution attempts performed so far.
  final int attemptCount;

  /// Maximum number of execution attempts before moving to dead-letter.
  final int maxAttempts;

  /// UTC timestamp when the entry was first enqueued.
  final DateTime createdAt;

  /// Earliest UTC timestamp at which the entry is eligible for retry.
  final DateTime? nextAttemptAt;

  /// UTC time at which the last attempt started.
  final DateTime? lastAttemptAt;

  /// String representation of the most recent failure or conflict error.
  final String? lastError;

  /// Returns a copy of this entry with the specified fields updated.
  ///
  /// Use [clearIdempotencyKey], [clearOrderingKey], [clearNextAttemptAt], or
  /// [clearLastError] to reset the corresponding nullable field to `null`.
  MutationEntry copyWith({
    String? id,
    String? type,
    Map<String, dynamic>? payload,
    String? idempotencyKey,
    bool clearIdempotencyKey = false,
    String? orderingKey,
    bool clearOrderingKey = false,
    MutationPriority? priority,
    MutationStatus? status,
    int? attemptCount,
    int? maxAttempts,
    DateTime? createdAt,
    DateTime? nextAttemptAt,
    bool clearNextAttemptAt = false,
    DateTime? lastAttemptAt,
    String? lastError,
    bool clearLastError = false,
  }) {
    return MutationEntry(
      id: id ?? this.id,
      type: type ?? this.type,
      payload: payload ?? this.payload,
      idempotencyKey: clearIdempotencyKey ? null : (idempotencyKey ?? this.idempotencyKey),
      orderingKey: clearOrderingKey ? null : (orderingKey ?? this.orderingKey),
      priority: priority ?? this.priority,
      status: status ?? this.status,
      attemptCount: attemptCount ?? this.attemptCount,
      maxAttempts: maxAttempts ?? this.maxAttempts,
      createdAt: createdAt ?? this.createdAt,
      nextAttemptAt: clearNextAttemptAt ? null : (nextAttemptAt ?? this.nextAttemptAt),
      lastAttemptAt: lastAttemptAt ?? this.lastAttemptAt,
      lastError: clearLastError ? null : (lastError ?? this.lastError),
    );
  }

  /// Serializes this entry to a JSON-compatible map.
  Map<String, dynamic> toJson() {
    return <String, dynamic>{
      'id': id,
      'type': type,
      'payload': deepCopyJsonMap(payload),
      'idempotencyKey': idempotencyKey,
      'orderingKey': orderingKey,
      'priority': priority.name,
      'status': status.name,
      'attemptCount': attemptCount,
      'maxAttempts': maxAttempts,
      'createdAt': createdAt.toUtc().toIso8601String(),
      'nextAttemptAt': nextAttemptAt?.toUtc().toIso8601String(),
      'lastAttemptAt': lastAttemptAt?.toUtc().toIso8601String(),
      'lastError': lastError,
    };
  }

  @override
  bool operator ==(Object other) {
    if (identical(this, other)) return true;
    return other is MutationEntry &&
        other.id == id &&
        other.type == type &&
        jsonValuesEqual(other.payload, payload) &&
        other.idempotencyKey == idempotencyKey &&
        other.orderingKey == orderingKey &&
        other.priority == priority &&
        other.status == status &&
        other.attemptCount == attemptCount &&
        other.maxAttempts == maxAttempts &&
        other.createdAt == createdAt &&
        other.nextAttemptAt == nextAttemptAt &&
        other.lastAttemptAt == lastAttemptAt &&
        other.lastError == lastError;
  }

  @override
  int get hashCode => Object.hash(
        id,
        type,
        jsonValueHash(payload),
        idempotencyKey,
        orderingKey,
        priority,
        status,
        attemptCount,
        maxAttempts,
        createdAt,
        nextAttemptAt,
        lastAttemptAt,
        lastError,
      );

  @override
  String toString() => 'MutationEntry(id: $id, type: $type, status: ${status.name}, '
      'priority: ${priority.name}, attemptCount: $attemptCount/$maxAttempts)';

  static String _readRequiredString(Map<String, dynamic> json, String key) {
    final value = json[key];
    if (value is! String) {
      throw FormatException('MutationEntry.$key must be a string.');
    }
    return value;
  }

  static int _readRequiredInt(Map<String, dynamic> json, String key) {
    final value = json[key];
    if (value is! int) {
      throw FormatException('MutationEntry.$key must be an integer.');
    }
    return value;
  }
}

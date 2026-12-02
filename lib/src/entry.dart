/// Where an [OutboxEntry] is in its life.
enum EntryStatus {
  /// Waiting to be sent, possibly after a failed attempt.
  pending,

  /// Given up on: out of attempts or failed permanently. Kept for inspection
  /// until you remove it.
  dead,
}

/// One queued operation.
///
/// Entries are immutable. Use [copyWith] to change them.
class OutboxEntry {
  /// Creates an entry.
  const OutboxEntry({
    required this.id,
    required this.type,
    required this.payload,
    required this.idempotencyKey,
    required this.createdAt,
    required this.nextAttemptAt,
    this.attempts = 0,
    this.status = EntryStatus.pending,
    this.lastError,
  });

  /// Unique, increasing identifier assigned by the store.
  final int id;

  /// What kind of operation this is, such as `transfer.create`.
  final String type;

  /// Data for the sender. Must be JSON-like if your store persists it.
  final Map<String, Object?> payload;

  /// Sent with every attempt so the server can ignore duplicates.
  final String idempotencyKey;

  /// When the entry was enqueued.
  final DateTime createdAt;

  /// Earliest time of the next attempt.
  final DateTime nextAttemptAt;

  /// Failed attempts so far.
  final int attempts;

  /// Current status.
  final EntryStatus status;

  /// A description of the last failure, if any.
  final String? lastError;

  /// A copy with the given fields replaced.
  OutboxEntry copyWith({
    DateTime? nextAttemptAt,
    int? attempts,
    EntryStatus? status,
    String? lastError,
  }) =>
      OutboxEntry(
        id: id,
        type: type,
        payload: payload,
        idempotencyKey: idempotencyKey,
        createdAt: createdAt,
        nextAttemptAt: nextAttemptAt ?? this.nextAttemptAt,
        attempts: attempts ?? this.attempts,
        status: status ?? this.status,
        lastError: lastError ?? this.lastError,
      );

  @override
  String toString() =>
      'OutboxEntry(#$id $type ${status.name} attempts=$attempts key=$idempotencyKey)';
}

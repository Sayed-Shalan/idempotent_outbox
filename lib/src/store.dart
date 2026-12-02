import 'entry.dart';

/// Where outbox entries live.
///
/// Implement this on top of SQLite, Hive, a file or anything else. The outbox
/// never holds entries in memory itself, so a store that persists survives app
/// restarts.
abstract class OutboxStore {
  /// Adds a new pending entry and returns it with its assigned id.
  ///
  /// If an entry with the same [idempotencyKey] already exists (in any status),
  /// the store must return that entry unchanged and add nothing.
  Future<OutboxEntry> add({
    required String type,
    required Map<String, Object?> payload,
    required String idempotencyKey,
    required DateTime now,
  });

  /// Pending entries whose `nextAttemptAt` is at or before [now], oldest id
  /// first.
  Future<List<OutboxEntry>> due(DateTime now);

  /// Replaces the stored entry with the same id.
  Future<void> update(OutboxEntry entry);

  /// Deletes an entry. Does nothing if it is not there.
  Future<void> remove(int id);

  /// All entries, oldest id first, in every status.
  Future<List<OutboxEntry>> all();
}

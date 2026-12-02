import 'entry.dart';
import 'store.dart';

/// An [OutboxStore] that keeps entries in memory. Use it for tests, or when
/// losing the queue on restart is acceptable.
class InMemoryOutboxStore implements OutboxStore {
  final Map<int, OutboxEntry> _entries = {};
  final Map<String, int> _byKey = {};
  int _nextId = 1;

  @override
  Future<OutboxEntry> add({
    required String type,
    required Map<String, Object?> payload,
    required String idempotencyKey,
    required DateTime now,
  }) async {
    final existing = _byKey[idempotencyKey];
    if (existing != null) {
      final entry = _entries[existing];
      if (entry != null) return entry;
    }
    final entry = OutboxEntry(
      id: _nextId++,
      type: type,
      payload: Map.unmodifiable(payload),
      idempotencyKey: idempotencyKey,
      createdAt: now,
      nextAttemptAt: now,
    );
    _entries[entry.id] = entry;
    _byKey[idempotencyKey] = entry.id;
    return entry;
  }

  @override
  Future<List<OutboxEntry>> due(DateTime now) async => [
        for (final e in _sorted())
          if (e.status == EntryStatus.pending && !e.nextAttemptAt.isAfter(now))
            e,
      ];

  @override
  Future<void> update(OutboxEntry entry) async {
    if (_entries.containsKey(entry.id)) _entries[entry.id] = entry;
  }

  @override
  Future<void> remove(int id) async {
    final e = _entries.remove(id);
    if (e != null) _byKey.remove(e.idempotencyKey);
  }

  @override
  Future<List<OutboxEntry>> all() async => _sorted();

  List<OutboxEntry> _sorted() =>
      _entries.values.toList()..sort((a, b) => a.id.compareTo(b.id));
}

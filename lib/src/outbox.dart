import 'dart:math';

import 'entry.dart';
import 'store.dart';

/// Sends one entry. Throw to report failure.
///
/// Always forward [OutboxEntry.idempotencyKey] to the server (for example as an
/// `Idempotency-Key` header) so a retry after a lost response is harmless.
typedef OutboxSender = Future<void> Function(OutboxEntry entry);

/// Throw this from a sender when retrying can never help, such as a 4xx
/// validation error. The entry becomes dead immediately.
class PermanentFailure implements Exception {
  /// Creates the failure.
  const PermanentFailure(this.message);

  /// What went wrong.
  final String message;

  @override
  String toString() => 'PermanentFailure: $message';
}

/// What one call to [Outbox.drain] did.
class DrainReport {
  /// Creates a report.
  const DrainReport({
    this.sent = 0,
    this.retryLater = 0,
    this.dead = 0,
    this.stoppedEarly = false,
  });

  /// Entries sent and removed.
  final int sent;

  /// Entries that failed and were scheduled for another attempt.
  final int retryLater;

  /// Entries that became dead during this drain.
  final int dead;

  /// Whether a strict-order drain stopped at a failure.
  final bool stoppedEarly;

  @override
  String toString() =>
      'DrainReport(sent: $sent, retryLater: $retryLater, dead: $dead, '
      'stoppedEarly: $stoppedEarly)';
}

/// A queue of operations to send when the network allows.
///
/// Typical use: call [enqueue] when the user acts, and [drain] on app start,
/// on connectivity changes and on a timer. [drain] is safe to call often;
/// overlapping calls are ignored.
class Outbox {
  /// Creates an outbox.
  ///
  /// [maxAttempts] is the number of failed attempts after which an entry
  /// becomes dead. [retryDelay] gives the wait after the n-th failure (1-based).
  /// With [strictOrder], a failure stops the drain so later entries never
  /// overtake an earlier one.
  Outbox({
    required this.store,
    required this.sender,
    this.maxAttempts = 5,
    Duration Function(int failures)? retryDelay,
    this.strictOrder = false,
    DateTime Function()? clock,
    String Function()? keyGenerator,
  })  : retryDelay = retryDelay ?? _defaultDelay,
        _clock = clock ?? DateTime.now,
        _newKey = keyGenerator ?? _randomKey {
    if (maxAttempts < 1) {
      throw ArgumentError.value(maxAttempts, 'maxAttempts', 'must be >= 1');
    }
  }

  /// Where entries are kept.
  final OutboxStore store;

  /// Delivers an entry.
  final OutboxSender sender;

  /// Failed attempts allowed before an entry is dead.
  final int maxAttempts;

  /// Wait after the n-th failure.
  final Duration Function(int failures) retryDelay;

  /// Whether a failure stops the drain.
  final bool strictOrder;

  final DateTime Function() _clock;
  final String Function() _newKey;
  bool _draining = false;

  /// Queues an operation and returns its entry.
  ///
  /// Pass [idempotencyKey] to make the call itself idempotent: enqueueing the
  /// same key twice returns the first entry and queues nothing new. Without
  /// one, a random key is generated.
  Future<OutboxEntry> enqueue(
    String type,
    Map<String, Object?> payload, {
    String? idempotencyKey,
  }) =>
      store.add(
        type: type,
        payload: payload,
        idempotencyKey: idempotencyKey ?? _newKey(),
        now: _clock(),
      );

  /// Sends every entry that is due.
  ///
  /// Returns immediately with an empty report if a drain is already running.
  Future<DrainReport> drain() async {
    if (_draining) return const DrainReport();
    _draining = true;
    try {
      var sent = 0, retry = 0, dead = 0;
      var stopped = false;
      for (final entry in await store.due(_clock())) {
        try {
          await sender(entry);
          await store.remove(entry.id);
          sent++;
        } catch (error) {
          final failures = entry.attempts + 1;
          final permanent = error is PermanentFailure;
          if (permanent || failures >= maxAttempts) {
            await store.update(entry.copyWith(
              attempts: failures,
              status: EntryStatus.dead,
              lastError: '$error',
            ));
            dead++;
          } else {
            await store.update(entry.copyWith(
              attempts: failures,
              nextAttemptAt: _clock().add(retryDelay(failures)),
              lastError: '$error',
            ));
            retry++;
          }
          if (strictOrder) {
            stopped = true;
            break;
          }
        }
      }
      return DrainReport(
        sent: sent,
        retryLater: retry,
        dead: dead,
        stoppedEarly: stopped,
      );
    } finally {
      _draining = false;
    }
  }

  /// Makes a dead entry pending again with its attempts reset.
  ///
  /// Returns false if no dead entry has [id].
  Future<bool> revive(int id) async {
    for (final e in await store.all()) {
      if (e.id == id && e.status == EntryStatus.dead) {
        await store.update(OutboxEntry(
          id: e.id,
          type: e.type,
          payload: e.payload,
          idempotencyKey: e.idempotencyKey,
          createdAt: e.createdAt,
          nextAttemptAt: _clock(),
        ));
        return true;
      }
    }
    return false;
  }
}

Duration _defaultDelay(int failures) {
  final seconds = min(300, pow(2, failures).toInt());
  return Duration(seconds: seconds);
}

String _randomKey() {
  final r = Random.secure();
  final bytes = List<int>.generate(16, (_) => r.nextInt(256));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  final h = bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
  return '${h.substring(0, 8)}-${h.substring(8, 12)}-${h.substring(12, 16)}-'
      '${h.substring(16, 20)}-${h.substring(20)}';
}

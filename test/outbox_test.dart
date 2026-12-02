import 'package:idempotent_outbox/idempotent_outbox.dart';
import 'package:test/test.dart';

void main() {
  late DateTime now;
  late InMemoryOutboxStore store;
  late List<OutboxEntry> sentEntries;
  late Object? failWith;
  var keyCounter = 0;

  Outbox make({
    int maxAttempts = 3,
    bool strict = false,
    Future<void> Function(OutboxEntry)? sender,
  }) =>
      Outbox(
        store: store,
        maxAttempts: maxAttempts,
        strictOrder: strict,
        clock: () => now,
        retryDelay: (n) => Duration(seconds: 10 * n),
        keyGenerator: () => 'gen-${keyCounter++}',
        sender: sender ??
            (e) async {
              if (failWith != null) throw failWith!;
              sentEntries.add(e);
            },
      );

  setUp(() {
    now = DateTime.utc(2026, 1, 1, 12);
    store = InMemoryOutboxStore();
    sentEntries = [];
    failWith = null;
    keyCounter = 0;
  });

  test('sends due entries in order and removes them', () async {
    final o = make();
    await o.enqueue('a', {'n': 1});
    await o.enqueue('b', {'n': 2});
    final r = await o.drain();
    expect(r.sent, 2);
    expect(sentEntries.map((e) => e.type), ['a', 'b']);
    expect(await store.all(), isEmpty);
  });

  test('empty drain is a no-op', () async {
    final r = await make().drain();
    expect(r.sent + r.retryLater + r.dead, 0);
    expect(r.toString(), contains('sent: 0'));
  });

  test('generates a distinct key when none is given', () async {
    final o = Outbox(store: store, sender: (e) async {}, clock: () => now);
    final a = await o.enqueue('a', {});
    final b = await o.enqueue('a', {});
    expect(a.idempotencyKey, isNot(b.idempotencyKey));
    expect(
        a.idempotencyKey,
        matches(RegExp(
            r'^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$')));
  });

  test('enqueue with the same key does not duplicate', () async {
    final o = make();
    final a = await o.enqueue('pay', {'amount': 5}, idempotencyKey: 'order-1');
    final b = await o.enqueue('pay', {'amount': 5}, idempotencyKey: 'order-1');
    expect(b.id, a.id);
    await o.drain();
    expect(sentEntries.length, 1);
  });

  test('the same key is sent on every attempt', () async {
    final keys = <String>[];
    var calls = 0;
    final o = make(sender: (e) async {
      keys.add(e.idempotencyKey);
      if (++calls < 3) throw Exception('net');
    });
    await o.enqueue('pay', {}, idempotencyKey: 'k-1');
    await o.drain();
    now = now.add(const Duration(seconds: 10));
    await o.drain();
    now = now.add(const Duration(seconds: 20));
    final r = await o.drain();
    expect(r.sent, 1);
    expect(keys, ['k-1', 'k-1', 'k-1']);
  });

  test('failure schedules a retry with the delay and records the error',
      () async {
    final o = make();
    await o.enqueue('a', {});
    failWith = Exception('offline');
    final r = await o.drain();
    expect(r.retryLater, 1);
    final e = (await store.all()).single;
    expect(e.attempts, 1);
    expect(e.nextAttemptAt, now.add(const Duration(seconds: 10)));
    expect(e.lastError, contains('offline'));
    expect(e.status, EntryStatus.pending);
  });

  test('entry is not retried before its time', () async {
    final o = make();
    await o.enqueue('a', {});
    failWith = Exception('x');
    await o.drain();
    failWith = null;
    now = now.add(const Duration(seconds: 9));
    expect((await o.drain()).sent, 0);
    now = now.add(const Duration(seconds: 1));
    expect((await o.drain()).sent, 1);
  });

  test('becomes dead after maxAttempts failures and stays stored', () async {
    final o = make(maxAttempts: 2);
    await o.enqueue('a', {});
    failWith = Exception('x');
    await o.drain();
    now = now.add(const Duration(minutes: 1));
    final r = await o.drain();
    expect(r.dead, 1);
    final e = (await store.all()).single;
    expect(e.status, EntryStatus.dead);
    expect(e.attempts, 2);
    now = now.add(const Duration(hours: 1));
    expect((await o.drain()).sent, 0);
  });

  test('PermanentFailure kills immediately', () async {
    final o = make();
    await o.enqueue('a', {});
    failWith = const PermanentFailure('422');
    final r = await o.drain();
    expect(r.dead, 1);
    expect((await store.all()).single.lastError, contains('422'));
    expect(const PermanentFailure('x').toString(), contains('x'));
  });

  test('one failure does not block others by default', () async {
    final o = make(sender: (e) async {
      if (e.type == 'bad') throw Exception('x');
      sentEntries.add(e);
    });
    await o.enqueue('bad', {});
    await o.enqueue('good', {});
    final r = await o.drain();
    expect(r.sent, 1);
    expect(r.retryLater, 1);
    expect(r.stoppedEarly, isFalse);
  });

  test('strictOrder stops at the first failure', () async {
    final o = make(
        strict: true,
        sender: (e) async {
          if (e.type == 'bad') throw Exception('x');
          sentEntries.add(e);
        });
    await o.enqueue('bad', {});
    await o.enqueue('good', {});
    final r = await o.drain();
    expect(r.sent, 0);
    expect(r.stoppedEarly, isTrue);
    expect(sentEntries, isEmpty);
    expect((await store.all()).length, 2);
  });

  test('overlapping drains do not double-send', () async {
    var calls = 0;
    late Outbox o;
    o = make(sender: (e) async {
      calls++;
      await Future<void>.delayed(const Duration(milliseconds: 20));
    });
    await o.enqueue('a', {});
    final results = await Future.wait([o.drain(), o.drain()]);
    expect(calls, 1);
    expect(results.map((r) => r.sent).toList()..sort(), [0, 1]);
  });

  test('drain can run again after a failure inside the sender', () async {
    final o = make();
    await o.enqueue('a', {});
    failWith = StateError('bug');
    await o.drain();
    failWith = null;
    now = now.add(const Duration(minutes: 1));
    expect((await o.drain()).sent, 1);
  });

  test('revive makes a dead entry pending with attempts reset', () async {
    final o = make(maxAttempts: 1);
    final e = await o.enqueue('a', {});
    failWith = Exception('x');
    await o.drain();
    expect((await store.all()).single.status, EntryStatus.dead);
    expect(await o.revive(e.id), isTrue);
    expect(await o.revive(e.id), isFalse);
    expect(await o.revive(12345), isFalse);
    failWith = null;
    expect((await o.drain()).sent, 1);
  });

  test('maxAttempts must be positive', () {
    expect(() => make(maxAttempts: 0), throwsArgumentError);
  });

  test('default retry delay grows and caps', () async {
    final o = Outbox(
        store: store,
        maxAttempts: 20,
        clock: () => now,
        sender: (e) async => throw Exception('x'));
    await o.enqueue('a', {});
    final delays = <Duration>[];
    for (var i = 0; i < 10; i++) {
      await o.drain();
      final e = (await store.all()).single;
      delays.add(e.nextAttemptAt.difference(now));
      now = e.nextAttemptAt;
    }
    expect(delays.first, const Duration(seconds: 2));
    expect(delays[1], const Duration(seconds: 4));
    expect(delays.last, const Duration(seconds: 300));
  });
}

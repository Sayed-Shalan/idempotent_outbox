import 'package:idempotent_outbox/idempotent_outbox.dart';
import 'package:test/test.dart';

void main() {
  final t0 = DateTime.utc(2026, 1, 1);

  test('assigns increasing ids', () async {
    final s = InMemoryOutboxStore();
    final a =
        await s.add(type: 'a', payload: {}, idempotencyKey: 'k1', now: t0);
    final b =
        await s.add(type: 'b', payload: {}, idempotencyKey: 'k2', now: t0);
    expect(b.id, greaterThan(a.id));
    expect((await s.all()).map((e) => e.type), ['a', 'b']);
  });

  test('same idempotency key returns the existing entry', () async {
    final s = InMemoryOutboxStore();
    final a =
        await s.add(type: 'a', payload: {'x': 1}, idempotencyKey: 'k', now: t0);
    final b = await s.add(
        type: 'other', payload: {'x': 2}, idempotencyKey: 'k', now: t0);
    expect(b.id, a.id);
    expect(b.payload['x'], 1);
    expect((await s.all()).length, 1);
  });

  test('payload is copied and unmodifiable', () async {
    final s = InMemoryOutboxStore();
    final p = <String, Object?>{'x': 1};
    final e = await s.add(type: 'a', payload: p, idempotencyKey: 'k', now: t0);
    p['x'] = 2;
    expect(e.payload['x'], 1);
    expect(() => e.payload['y'] = 1, throwsUnsupportedError);
  });

  test('due filters by time and status, ordered by id', () async {
    final s = InMemoryOutboxStore();
    final a = await s.add(type: 'a', payload: {}, idempotencyKey: '1', now: t0);
    final b = await s.add(type: 'b', payload: {}, idempotencyKey: '2', now: t0);
    final c = await s.add(type: 'c', payload: {}, idempotencyKey: '3', now: t0);
    await s
        .update(b.copyWith(nextAttemptAt: t0.add(const Duration(minutes: 1))));
    await s.update(c.copyWith(status: EntryStatus.dead));
    expect((await s.due(t0)).map((e) => e.id), [a.id]);
    final later = await s.due(t0.add(const Duration(minutes: 1)));
    expect(later.map((e) => e.id), [a.id, b.id]);
  });

  test('remove frees the key and ignores unknown ids', () async {
    final s = InMemoryOutboxStore();
    final a = await s.add(type: 'a', payload: {}, idempotencyKey: 'k', now: t0);
    await s.remove(a.id);
    await s.remove(999);
    expect(await s.all(), isEmpty);
    final again =
        await s.add(type: 'a', payload: {}, idempotencyKey: 'k', now: t0);
    expect(again.id, isNot(a.id));
  });

  test('update of a missing entry does nothing', () async {
    final s = InMemoryOutboxStore();
    final a = await s.add(type: 'a', payload: {}, idempotencyKey: 'k', now: t0);
    await s.remove(a.id);
    await s.update(a.copyWith(attempts: 3));
    expect(await s.all(), isEmpty);
  });

  test('copyWith keeps untouched fields', () {
    final e = OutboxEntry(
        id: 1,
        type: 't',
        payload: const {},
        idempotencyKey: 'k',
        createdAt: t0,
        nextAttemptAt: t0,
        lastError: 'old');
    final c = e.copyWith(attempts: 2);
    expect(c.attempts, 2);
    expect(c.lastError, 'old');
    expect(c.idempotencyKey, 'k');
    expect(c.toString(), contains('#1 t pending'));
  });
}

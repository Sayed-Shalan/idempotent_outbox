# idempotent_outbox

[![CI](https://github.com/Sayed-Shalan/idempotent_outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/Sayed-Shalan/idempotent_outbox/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A small offline outbox for Dart. Queue operations while the network is down,
send them later with an idempotency key, retry with backoff, and dead-letter
what can never succeed. Pure Dart, no dependencies, storage is pluggable.

The pattern is useful for anything where a lost or doubled request hurts:
transfers, orders, form submissions, sync writes.

## Install

```sh
dart pub add idempotent_outbox
```

## Usage

```dart
import 'package:idempotent_outbox/idempotent_outbox.dart';

final outbox = Outbox(
  store: InMemoryOutboxStore(), // swap for your own OutboxStore
  sender: (entry) async {
    final res = await api.post(
      '/transfers',
      headers: {'Idempotency-Key': entry.idempotencyKey},
      body: entry.payload,
    );
    if (res.status >= 400 && res.status < 500) {
      throw PermanentFailure('rejected: ${res.status}'); // never retry
    }
    if (res.status >= 500) throw Exception('server error'); // retry later
  },
);

// The user taps "Send". This never throws and never waits for the network.
await outbox.enqueue(
  'transfer.create',
  {'to': 'acct-9', 'minor': 12500},
  idempotencyKey: 'transfer-2026-001', // double taps are ignored
);

// Call on app start, on connectivity change and on a timer.
final report = await outbox.drain();
```

A runnable version is in [`example/main.dart`](example/main.dart).

## How it behaves

- `enqueue` with a key that already exists returns the existing entry, even if
  that entry is dead. Use a fresh key for a deliberate resend, or call `revive`.
- Each entry is sent with the same key on every attempt, so a retry after a lost
  response is safe if the server honours the key.
- A failed send waits `retryDelay(failures)` (default 2, 4, 8 ... capped at 300
  seconds). After `maxAttempts` failures, or on `PermanentFailure`, the entry
  becomes dead and stays in the store until you remove or revive it.
- `drain` ignores overlapping calls, so it is safe to trigger from several
  places. With `strictOrder: true` a failure stops the drain so later entries
  cannot overtake it.
- `clock`, `keyGenerator` and `retryDelay` are injectable for tests.

## Limitations

- `InMemoryOutboxStore` loses everything when the process ends. For a real app,
  implement the four-method `OutboxStore` on top of SQLite, Hive or a file.
- Delivery is at least once. Exactly-once effects need a server that honours the
  idempotency key.
- It does not watch connectivity or run timers for you. Call `drain` yourself.
- There is no cross-process locking. Use one outbox per store.
- The default key generator uses `Random.secure` to build a random UUID-shaped
  key. It is not a registered UUID library.

## License

MIT. See [LICENSE](LICENSE).

## 0.1.0

- Initial release.
- `Outbox` with enqueue, drain, revive, retry delay and strict ordering.
- Idempotency keys, deduplicated at enqueue time.
- `OutboxStore` interface and `InMemoryOutboxStore`.
- `PermanentFailure` for errors that must not be retried.

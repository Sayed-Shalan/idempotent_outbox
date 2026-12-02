// ignore_for_file: avoid_print
import 'package:idempotent_outbox/idempotent_outbox.dart';

Future<void> main() async {
  var online = false;

  final outbox = Outbox(
    store: InMemoryOutboxStore(),
    retryDelay: (n) => Duration(milliseconds: 10 * n),
    sender: (entry) async {
      if (!online) throw Exception('no connection');
      // Forward the key so the server can drop duplicates.
      print('POST ${entry.type} key=${entry.idempotencyKey} ${entry.payload}');
    },
  );

  // The user acts while offline. Enqueueing is instant and never throws.
  await outbox.enqueue('transfer.create', {'to': 'acct-9', 'minor': 12500},
      idempotencyKey: 'transfer-2026-001');
  // A double tap with the same key does not queue a second transfer.
  await outbox.enqueue('transfer.create', {'to': 'acct-9', 'minor': 12500},
      idempotencyKey: 'transfer-2026-001');

  print(await outbox.drain()); // fails, scheduled for retry

  online = true;
  await Future<void>.delayed(const Duration(milliseconds: 30));
  print(await outbox.drain()); // sent
}

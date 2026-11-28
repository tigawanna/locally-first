import { createTransaction, type Collection } from "@tanstack/db";

import type { OutboxEntry } from "../core/types";

/**
 * Commits every outbox insert/delete in one TanStack persistence transaction.
 * The mutation callback stays synchronous; all queries and payload construction
 * must happen before calling this helper.
 */
export async function runOutboxTransaction(
  outbox: Collection<OutboxEntry, string>,
  write: () => void,
): Promise<void> {
  const transaction = createTransaction({
    autoCommit: false,
    mutationFn: async ({ transaction: pending }) => {
      await outbox.utils.acceptMutations(pending);
    },
  });

  transaction.mutate(write);
  await transaction.commit();
}

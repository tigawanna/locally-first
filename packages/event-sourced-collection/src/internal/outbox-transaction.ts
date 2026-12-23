import { createTransaction, type Collection } from "@tanstack/db";

/**
 * Commits every insert/update/delete on one internal collection in one TanStack
 * persistence transaction. The mutation callback stays synchronous; all queries
 * and payload construction must happen before calling this helper.
 *
 * Pass all rows to a single `insert`/`update`/`delete` call. TanStack merges
 * the whole transaction again on every call, so one call per row takes time
 * that grows with the square of the row count.
 */
export async function runCollectionTransaction<TEntry extends object>(
  collection: Collection<TEntry, string>,
  write: () => void,
): Promise<void> {
  const transaction = createTransaction({
    autoCommit: false,
    mutationFn: async ({ transaction: pending }) => {
      await collection.utils.acceptMutations(pending);
    },
  });

  transaction.mutate(write);
  await transaction.commit();
}

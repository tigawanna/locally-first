import { type Collection, createLiveQueryCollection, eq, ilike } from "@tanstack/react-db";

import type { StepMeasurements } from "../../../../apps/bench-web/src/benchmark-step.ts";
import type { LibraryItem } from "../../../../apps/bench-web/src/library-item.ts";

type Items = Collection<LibraryItem, string>;

/** Times the live queries a list screen makes, from "asked" to "has its rows". */
export async function timeQueries(items: Items, repeats: number): Promise<StepMeasurements> {
  const queries = {
    "newest 50 active": () =>
      createLiveQueryCollection((q) =>
        q
          .from({ item: items })
          .where(({ item }) => eq(item.status, "active"))
          .orderBy(({ item }) => item.createdAt, "desc")
          .limit(50),
      ),
    "search titles, 50 newest": () =>
      createLiveQueryCollection((q) =>
        q
          .from({ item: items })
          .where(({ item }) => ilike(item.title, "%number 99%"))
          .orderBy(({ item }) => item.createdAt, "desc")
          .limit(50),
      ),
    "first 50 titles": () =>
      createLiveQueryCollection((q) =>
        q
          .from({ item: items })
          .orderBy(({ item }) => item.title, { direction: "asc", stringSort: "lexical" })
          .limit(50),
      ),
    "every row": () => createLiveQueryCollection((q) => q.from({ item: items })),
  };
  const measurements: Record<string, number[]> = {};
  for (const [name, createQuery] of Object.entries(queries)) {
    for (let repeat = 0; repeat < repeats; repeat++) {
      const startedAt = performance.now();
      const query = createQuery();
      await query.preload();
      (measurements[`${name}, ms`] ??= []).push(performance.now() - startedAt);
      measurements[`${name}, rows`] = [query.size];
      await query.cleanup();
      // Lets an on-demand collection drop the rows again.
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
  return measurements;
}

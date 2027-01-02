import type { SqlExecutor, TableDefinitions } from "../src/index";
import type { LibraryItem } from "../../../apps/bench-web/src/library-item";

/** What the benchmark's app has in its migrations. */
export const itemTableStatements = [
  `CREATE TABLE items (
    id TEXT PRIMARY KEY NOT NULL, title TEXT NOT NULL, overview TEXT NOT NULL,
    status TEXT NOT NULL, rating REAL NOT NULL, favorite BOOLEAN NOT NULL,
    tags JSON NOT NULL, external_ids JSON NOT NULL,
    created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL
  )`,
  `CREATE INDEX items_created_at ON items(created_at)`,
  `CREATE INDEX items_status ON items(status, created_at)`,
];

export const itemTables = {
  items: {
    columns: {
      external_ids: { field: "externalIds" },
      created_at: { field: "createdAt" },
      updated_at: { field: "updatedAt" },
    },
  },
} satisfies TableDefinitions;

/** One statement for all rows, as an app would write an import. */
export async function insertItems(app: SqlExecutor, items: LibraryItem[]): Promise<void> {
  await app.execute(
    `INSERT INTO items SELECT value ->> 'id', value ->> 'title', value ->> 'overview',
       value ->> 'status', value ->> 'rating', value ->> 'favorite', value -> 'tags',
       value -> 'externalIds', value ->> 'createdAt', value ->> 'updatedAt'
     FROM json_each(?)`,
    [JSON.stringify(items)],
  );
}

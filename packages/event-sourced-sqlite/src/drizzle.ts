import { getTableColumns } from "drizzle-orm";
import { toCamelCase, toSnakeCase } from "drizzle-orm/casing";
import { getTableConfig, type SQLiteColumn, type SQLiteTable } from "drizzle-orm/sqlite-core";

import type { Migrate } from "./event-log";
import type { ColumnDefinition, ColumnKind, TableDefinition, TableDefinitions } from "./tables";

export type SyncedTablesOptions = {
  /** The same value as in `drizzle({ casing })`, when you use it. */
  casing?: "snake_case" | "camelCase";
  /** Columns that stay on this device, by table and property name. */
  localOnly?: Readonly<Record<string, ReadonlyArray<string>>>;
};

function kindOf(column: SQLiteColumn): ColumnKind {
  // Drizzle stores JSON and big integers of a blob column as bytes.
  if (column.getSQLType() === "blob") return "blob";
  if (column.dataType === "boolean") return "boolean";
  if (column.dataType === "json") return "json";
  return "plain";
}

/**
 * Describes Drizzle tables to the event log. Events use the property names of
 * your Drizzle schema, so `listId: text("list_id")` is sent as `listId`.
 *
 * Values are sent as SQLite stores them. A `timestamp` column travels as the
 * number of seconds, for example.
 *
 * @example
 * ```ts
 * const events = await openEventLog({
 *   db: expoSqlite(database, openDatabaseSync),
 *   migrate: drizzleMigrations(migrations, (all) => migrate(db, all)),
 *   tables: syncedTables({ todos, lists }),
 * })
 * ```
 */
export function syncedTables(
  tables: Readonly<Record<string, SQLiteTable>>,
  options: SyncedTablesOptions = {},
): TableDefinitions {
  const { casing, localOnly = {} } = options;

  function nameOf(column: SQLiteColumn): string {
    if (!column.keyAsName || casing === undefined) return column.name;
    return casing === "snake_case" ? toSnakeCase(column.name) : toCamelCase(column.name);
  }

  function describe(collectionId: string, table: SQLiteTable): TableDefinition {
    const { name, primaryKeys } = getTableConfig(table);
    const columns: Record<string, ColumnDefinition | false> = {};
    // One column can also be named in `primaryKey({ columns: [table.id] })`.
    const composite = primaryKeys[0]?.columns;
    let key = composite?.length === 1 ? nameOf(composite[0] as SQLiteColumn) : undefined;
    const properties = getTableColumns(table) as Record<string, SQLiteColumn>;
    for (const property of localOnly[collectionId] ?? []) {
      if (!Object.hasOwn(properties, property)) {
        throw new Error(`"${collectionId}" has no column "${property}" to keep on this device.`);
      }
    }
    for (const [property, column] of Object.entries(properties)) {
      const columnName = nameOf(column);
      if (column.primary) key = columnName;
      if (localOnly[collectionId]?.includes(property)) columns[columnName] = false;
      else columns[columnName] = { field: property, kind: kindOf(column) };
    }
    return { table: name, key, columns };
  }

  return Object.fromEntries(
    Object.entries(tables).map(([collectionId, table]) => [
      collectionId,
      describe(collectionId, table),
    ]),
  );
}

/**
 * Runs the migrations drizzle-kit generated for Expo or op-sqlite, but only
 * when there is a new one. The name of the newest one is the version.
 *
 * @example
 * ```ts
 * import migrations from "./drizzle/migrations"
 *
 * migrate: drizzleMigrations(migrations, (all) => migrate(db, all))
 * ```
 */
export function drizzleMigrations<
  TMigrations extends { journal: { entries: ReadonlyArray<{ tag: string }> } },
>(migrations: TMigrations, run: (migrations: TMigrations) => unknown): Migrate {
  const newest = migrations.journal.entries.at(-1);
  return { version: newest?.tag ?? "none", run: () => run(migrations) };
}

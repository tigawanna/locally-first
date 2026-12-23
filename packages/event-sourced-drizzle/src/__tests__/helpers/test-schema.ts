/**
 * Tables for the tests. The sync tables are the shipped definitions, so the
 * whole suite runs on what an app gets.
 */
import { boolean, pgTable, text as pgText } from "drizzle-orm/pg-core";
import { getTableConfig as getPgTableConfig, type PgTable } from "drizzle-orm/pg-core";
import { getTableConfig, integer, sqliteTable, text } from "drizzle-orm/sqlite-core";
import type { SQLiteTable } from "drizzle-orm/sqlite-core";

import * as pgSchema from "../../schema/pg";
import * as sqliteSchema from "../../schema/sqlite";

export const sqliteOutbox = sqliteSchema.defineOutboxTable();
export const sqliteInbox = sqliteSchema.defineInboxTable();
export const sqliteSyncMeta = sqliteSchema.defineSyncMetaTable();
export const sqliteDeadLetter = sqliteSchema.defineDeadLetterTable();

export const sqliteTodos = sqliteTable("todos", {
  id: text("id").primaryKey(),
  title: text("title").notNull(),
  done: integer("done", { mode: "boolean" }).notNull().default(false),
});

export const pgOutbox = pgSchema.defineOutboxTable();
export const pgInbox = pgSchema.defineInboxTable();
export const pgSyncMeta = pgSchema.defineSyncMetaTable();
export const pgDeadLetter = pgSchema.defineDeadLetterTable();

export const pgTodos = pgTable("todos", {
  id: pgText("id").primaryKey(),
  title: pgText("title").notNull(),
  done: boolean("done").notNull().default(false),
});

type ColumnInfo = {
  name: string;
  primary: boolean;
  notNull: boolean;
  default: unknown;
  getSQLType: () => string;
};

/** One column as SQL, for CREATE TABLE and ALTER TABLE ... ADD COLUMN. */
export function columnSql(column: ColumnInfo): string {
  const parts = [column.name, column.getSQLType()];
  if (column.primary) parts.push("PRIMARY KEY");
  if (column.notNull) parts.push("NOT NULL");
  if (typeof column.default === "string") parts.push(`DEFAULT '${column.default}'`);
  else if (column.default !== undefined) parts.push(`DEFAULT ${JSON.stringify(column.default)}`);
  return parts.join(" ");
}

function createTableSql(name: string, columns: readonly ColumnInfo[]): string {
  return `CREATE TABLE ${name} (${columns.map(columnSql).join(", ")});`;
}

function sqliteTableSql(table: SQLiteTable): string {
  const { name, columns } = getTableConfig(table);
  return createTableSql(name, columns);
}

function pgTableSql(table: PgTable): string {
  const { name, columns } = getPgTableConfig(table);
  return createTableSql(name, columns);
}

/** Generated from the definitions, so the two cannot differ. */
export const SQLITE_DDL = [sqliteOutbox, sqliteInbox, sqliteSyncMeta, sqliteDeadLetter, sqliteTodos]
  .map(sqliteTableSql)
  .join("\n");

export const PG_DDL = [pgOutbox, pgInbox, pgSyncMeta, pgDeadLetter, pgTodos]
  .map(pgTableSql)
  .join("\n");

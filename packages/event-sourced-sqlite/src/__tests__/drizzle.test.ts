import { and, asc, count, eq, gt, like, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/expo-sqlite/driver";
import { migrate } from "drizzle-orm/expo-sqlite/migrator";
import { blob, index, integer, real, sqliteTable, text } from "drizzle-orm/sqlite-core";
import { describe, expect, it } from "vite-plus/test";

import { expoSqlite } from "../adapters";
import { drizzleMigrations, syncedTables } from "../drizzle";
import { openEventLog } from "../event-log";
import type { SyncTransport } from "../types";
import {
  asExpoDatabase,
  type Connection,
  connect,
  createFile,
  createMockSyncBackend,
  openExpoDatabase,
} from "./helpers";

const lists = sqliteTable("app_lists", {
  id: text("id").primaryKey(),
  name: text("name").notNull(),
});

const todos = sqliteTable(
  "app_todos",
  {
    id: text("id").primaryKey(),
    listId: text("list_id").references(() => lists.id, { onDelete: "cascade" }),
    title: text("title").notNull(),
    isDone: integer("is_done", { mode: "boolean" }).notNull().default(false),
    createdAt: integer("created_at", { mode: "timestamp" }).notNull(),
    tags: text("tags", { mode: "json" }).$type<string[]>(),
    price: real("price"),
    photo: blob("photo", { mode: "buffer" }),
    draft: text("draft"),
  },
  (table) => [index("todos_open").on(table.isDone, table.createdAt)],
);

/** What `drizzle-kit generate` writes for these tables. */
const migration = `
  CREATE TABLE app_lists (id text PRIMARY KEY NOT NULL, name text NOT NULL);
  CREATE TABLE app_todos (
    id text PRIMARY KEY NOT NULL, list_id text, title text NOT NULL,
    is_done integer DEFAULT false NOT NULL, created_at integer NOT NULL,
    tags text, price real, photo blob, draft text,
    FOREIGN KEY (list_id) REFERENCES app_lists(id) ON UPDATE no action ON DELETE cascade
  );
  CREATE INDEX todos_open ON app_todos (is_done, created_at);`;

/** The module that drizzle-kit writes for Expo. */
const migrations = {
  journal: { entries: [{ idx: 0, when: 1_760_000_000_000, tag: "0000_start", breakpoints: true }] },
  migrations: { m0000: migration.replaceAll(";\n", ";\n--> statement-breakpoint\n") },
};

/** The statement API of expo-sqlite, as far as Drizzle's driver uses it. */
function withExpoStatements(connection: Connection) {
  return Object.assign(asExpoDatabase(connection), {
    execSync: (source: string) => void connection.exec(source),
    prepareSync: (source: string) => {
      const statement = connection.prepare(source);
      return {
        executeSync: (params: unknown[]) => {
          if (statement.reader) return { getAllSync: () => statement.all(...params) };
          const { changes, lastInsertRowid } = statement.run(...params);
          return { changes, lastInsertRowId: Number(lastInsertRowid) };
        },
        executeForRawResultSync: (params: unknown[]) => ({
          getAllSync: () => statement.raw().all(...params),
        }),
      };
    },
  });
}

async function openApp(sync?: SyncTransport) {
  const expoDatabase = withExpoStatements(connect(createFile()));
  const db = drizzle(expoDatabase as never);
  const events = await openEventLog({
    db: expoSqlite(expoDatabase, openExpoDatabase),
    migrate: drizzleMigrations(migrations, (all) => migrate(db, all)),
    tables: syncedTables({ lists, todos }, { localOnly: { todos: ["draft"] } }),
    sync,
  });
  return { db, events };
}

const createdAt = new Date("2026-05-01T10:00:00Z");

describe("Drizzle's Expo driver", () => {
  it("writes and queries the app's tables, and the event log syncs them", async () => {
    const backend = createMockSyncBackend();
    const phone = await openApp(backend);
    const laptop = await openApp(backend);
    phone.db.insert(lists).values({ id: "l1", name: "Trip" }).run();
    phone.db
      .insert(todos)
      .values([
        { id: "t1", listId: "l1", title: "Pack", createdAt, tags: ["a", "b"], price: 1.5 },
        { id: "t2", listId: "l1", title: "Book", createdAt, isDone: true, draft: "only here" },
      ])
      .run();
    phone.db.update(todos).set({ price: 2 }).where(eq(todos.title, "Pack")).run();
    await phone.events.sync();
    expect(backend.events.filter((event) => event.key === "t1").at(-1)!.payload).toEqual({
      id: "t1",
      listId: "l1",
      title: "Pack",
      isDone: false,
      createdAt: createdAt.getTime() / 1000,
      tags: ["a", "b"],
      price: 2,
      photo: null,
    });

    await laptop.events.sync();
    const expected = phone.db.select().from(todos).orderBy(todos.id).all();
    const received = laptop.db.select().from(todos).orderBy(todos.id).all();
    expect(received).toEqual(expected.map((row) => ({ ...row, draft: null })));
    expect(
      laptop.db
        .select({ list: lists.name, total: count() })
        .from(todos)
        .innerJoin(lists, eq(todos.listId, lists.id))
        .where(and(eq(todos.isDone, false), gt(todos.price, 1), like(todos.title, "P%")))
        .groupBy(lists.id)
        .orderBy(asc(lists.name))
        .all(),
    ).toEqual([{ list: "Trip", total: 1 }]);
  });

  it("groups the writes of db.transaction inside events.transaction, and rolls back alone", async () => {
    const { db, events } = await openApp();
    await events.transaction(() => {
      db.insert(lists).values({ id: "l1", name: "Trip" }).run();
      db.insert(todos).values({ id: "t1", title: "Pack", createdAt }).run();
    });
    expect(() =>
      db.transaction((tx) => {
        tx.insert(lists).values({ id: "l2", name: "Lost" }).run();
        throw new Error("no");
      }),
    ).toThrow("no");
    db.transaction((tx) => tx.insert(lists).values({ id: "l3", name: "Kept" }).run());
    const pending = await events.pendingEvents();
    expect(pending.map(({ type, key }) => `${type}:${key}`)).toEqual([
      "insert:l1",
      "insert:t1",
      "insert:l3",
    ]);
    expect(pending[0]!.txId).toBe(pending[1]!.txId);
    expect(pending[0]!.txId).not.toBeNull();
  });

  it("uses the app's index", async () => {
    const { db } = await openApp();
    const query = db
      .select()
      .from(todos)
      .where(eq(todos.isDone, false))
      .orderBy(todos.createdAt)
      .limit(50)
      .toSQL();
    const plan = db.all(sql.raw(`EXPLAIN QUERY PLAN ${query.sql.replaceAll("?", "1")}`));
    expect(JSON.stringify(plan)).toContain("todos_open");
    expect(JSON.stringify(plan)).not.toContain("TEMP B-TREE");
  });
});

describe("syncedTables", () => {
  it("follows Drizzle's casing option and rejects unknown local columns", () => {
    const people = sqliteTable("people", {
      personId: text().primaryKey(),
      firstName: text(),
      data: blob({ mode: "json" }),
    });
    expect(syncedTables({ people }, { casing: "snake_case" })).toEqual({
      people: {
        table: "people",
        key: "person_id",
        columns: {
          person_id: { field: "personId", kind: "plain" },
          first_name: { field: "firstName", kind: "plain" },
          data: { field: "data", kind: "blob" },
        },
      },
    });
    expect(() => syncedTables({ people }, { localOnly: { people: ["nope"] } })).toThrow(/nope/);
  });
});

import { createCollection, eq, queryOnce } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";
import { describe, expect, it } from "vite-plus/test";

import { createEventSourcedDB } from "../../core/create-event-sourced-db";
import type { CreateCollectionFn } from "../../core/persisted-collection";
import type { EventSourcedDBConfig } from "../../core/types";
import { createMockSyncBackend } from "../../testing";
import { makeTodo, openTempSqlite, pickTodo, type Todo } from "../helpers/node-db";

type LazyTodoDefs = {
  todos: { getKey: (todo: Todo) => string; loading: "all" | "onDemand" };
};

/**
 * Opens the same file again and again. The previous database is disposed but the
 * sqlite handle stays open, so a reopen sees exactly what reached the disk.
 */
function createReopener(loading: "all" | "onDemand" = "onDemand") {
  const { sqlite } = openTempSqlite();
  return {
    sqlite,
    open: (options: Partial<EventSourcedDBConfig<LazyTodoDefs>> = {}) =>
      createEventSourcedDB<LazyTodoDefs>({
        ...options,
        persistence: createNodeSQLitePersistence({ database: sqlite }),
        createCollection: createCollection as CreateCollectionFn,
        persistedCollectionOptions,
        collections: { todos: { getKey: (todo: Todo) => todo.id, loading } },
      }),
  };
}

type LazyDb = Awaited<ReturnType<ReturnType<typeof createReopener>["open"]>>;

async function readTodo(db: LazyDb, id: string): Promise<Todo | undefined> {
  const rows = await queryOnce((q) =>
    q.from({ todo: db.collections.todos }).where(({ todo }) => eq(todo.id, id)),
  );
  return pickTodo(rows[0] as Todo | undefined);
}

async function readAllTodos(db: LazyDb): Promise<Todo[]> {
  const rows = await queryOnce((q) => q.from({ todo: db.collections.todos }));
  return (rows as Todo[]).map((row) => pickTodo(row)!).sort((a, b) => a.id.localeCompare(b.id));
}

/** Rewinds confirmed writes to "prepared", as if the app stopped right after them. */
function markAllPrepared(sqlite: Database.Database): number {
  const tables = sqlite
    .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
    .all() as Array<{ name: string }>;
  let changed = 0;
  for (const { name } of tables) {
    const columns = sqlite.prepare(`PRAGMA table_info("${name}")`).all() as Array<{ name: string }>;
    if (!columns.some((column) => column.name === "value")) continue;
    const result = sqlite
      .prepare(`UPDATE "${name}" SET value = replace(value, ?, ?) WHERE value LIKE ?`)
      .run(`"syncStatus":"pending"`, `"syncStatus":"prepared"`, `%"localSeq"%`);
    changed += result.changes;
  }
  return changed;
}

describe("a collection loaded on demand", () => {
  it("opens without reading its rows, and queries still find them", async () => {
    const { open } = createReopener();
    const first = await open();
    await first.collections.todos.insert([makeTodo("t1"), makeTodo("t2")]).when("settled");
    first.dispose();

    const second = await open();
    expect(second.collections.todos.size).toBe(0);
    expect(await readTodo(second, "t2")).toEqual(makeTodo("t2"));
  });

  it("does not discard unpushed events for rows that are not loaded", async () => {
    const { open } = createReopener();
    const backend = createMockSyncBackend();
    const first = await open();
    await first.collections.todos.insert([makeTodo("t1"), makeTodo("t2")]).when("settled");
    first.dispose();

    // Reopening runs recovery over prepared events while no todo is in memory.
    const second = await open({ sync: backend });
    expect(second.getSyncStatus().pendingCount).toBe(2);
    expect((await second.sync()).pushed).toBe(2);
    expect(new Set(backend.events.map((event) => event.key))).toEqual(new Set(["t1", "t2"]));
  });

  it("still discards an event whose row never reached the disk", async () => {
    const { open, sqlite } = createReopener();
    const first = await open();
    await first.collections.todos.insert(makeTodo("t1")).when("settled");
    await first.collections.todos.insert(makeTodo("t2")).when("settled");
    first.dispose();
    const table = sqlite
      .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
      .all()
      .map((row) => (row as { name: string }).name)
      .find((name) => {
        try {
          return sqlite
            .prepare(`SELECT 1 FROM "${name}" WHERE json_extract(value, '$.title') = 'Task'`)
            .get();
        } catch {
          return false;
        }
      });
    sqlite.prepare(`DELETE FROM "${table}" WHERE value LIKE '%"t1"%'`).run();

    const second = await open();
    const events = [...second.collections.outbox.values()];
    expect(events.map((event) => [event.key, event.syncStatus])).toEqual([["t2", "pending"]]);
  });

  it("keeps a delete that is in flight while a sync runs recovery", async () => {
    const { open } = createReopener();
    const backend = createMockSyncBackend();
    const db = await open({ sync: backend });
    await db.collections.todos.insert(makeTodo("t1")).when("settled");
    await db.sync();
    await readTodo(db, "t1");
    const live = db.collections.todos.subscribeChanges(() => {}, { includeInitialState: true });
    await readTodo(db, "t1");

    const deletion = db.collections.todos.delete("t1");
    await db.sync();
    await deletion.when("settled");
    await db.sync();
    live.unsubscribe();

    expect(backend.events.map((event) => event.type)).toEqual(["insert", "delete"]);
    expect(await readTodo(db, "t1")).toBeUndefined();
  });

  it("rejects an insert over a stored row instead of overwriting it", async () => {
    const { open } = createReopener();
    const first = await open();
    await first.collections.todos
      .insert(makeTodo("settings", "chosen by the user"))
      .when("settled");
    first.dispose();

    // What a seeder does: nothing in memory, so it writes the defaults.
    const second = await open();
    expect(second.collections.todos.get("settings")).toBeUndefined();
    await expect(
      second.collections.todos.insert(makeTodo("settings", "default")).when("settled"),
    ).rejects.toThrow(/already exists/);

    expect(await readTodo(second, "settings")).toEqual(makeTodo("settings", "chosen by the user"));
    expect(second.collections.outbox.size).toBe(1);
  });

  it("applies pulled updates and deletes to rows that are not loaded", async () => {
    const { open } = createReopener();
    const backend = createMockSyncBackend();
    const other = await createReopener("all").open({ sync: backend });
    await other.collections.todos
      .insert([makeTodo("t1"), makeTodo("t2"), makeTodo("t3")])
      .when("settled");
    await other.sync();

    const first = await open({ sync: backend });
    await first.sync();
    first.dispose();

    await other.collections.todos
      .update("t1", (draft) => {
        draft.title = "Changed elsewhere";
      })
      .when("settled");
    await other.collections.todos.delete("t2").when("settled");
    await other.sync();

    const second = await open({ sync: backend });
    expect((await second.sync()).pulled).toBe(2);
    second.dispose();

    const third = await open();
    expect(await readAllTodos(third)).toEqual([
      makeTodo("t1", "Changed elsewhere"),
      makeTodo("t3"),
    ]);
  });

  it("resetLocalReplica removes rows that were never loaded", async () => {
    const { open } = createReopener();
    const backend = createMockSyncBackend();
    const first = await open({ sync: backend });
    await first.collections.todos.insert([makeTodo("t1"), makeTodo("t2")]).when("settled");
    await first.sync();
    first.dispose();

    const second = await open({ sync: backend });
    expect((await second.resetLocalReplica()).removedRows).toBe(2);
    second.dispose();

    const third = await open();
    expect(await readAllTodos(third)).toEqual([]);
  });

  it("a replaced backend clears rows that were never loaded", async () => {
    const { open } = createReopener();
    const oldBackend = createMockSyncBackend({ backendId: "old" });
    const author = await createReopener("all").open({ sync: oldBackend });
    await author.collections.todos.insert(makeTodo("only-on-old-backend")).when("settled");
    await author.sync();

    const first = await open({ sync: oldBackend });
    await first.sync();
    first.dispose();

    const second = await open({
      sync: createMockSyncBackend({ backendId: "new" }),
      backendMismatch: "resetCursor",
    });
    await second.sync();
    expect(await readAllTodos(second)).toEqual([]);
  });

  it("recovers prepared deletes and updates by reading the disk", async () => {
    const { open, sqlite } = createReopener();
    const first = await open();
    await first.collections.todos.insert([makeTodo("t1"), makeTodo("t2")]).when("settled");
    await first.collections.todos
      .update("t1", (draft) => {
        draft.title = "Edited";
      })
      .when("settled");
    await first.collections.todos.delete("t2").when("settled");
    first.dispose();
    markAllPrepared(sqlite);

    const second = await open();
    const events = [...second.collections.outbox.values()].sort((a, b) => a.localSeq - b.localSeq);
    expect(events.map((event) => [event.key, event.type])).toEqual([
      ["t1", "insert"],
      ["t2", "insert"],
      ["t2", "delete"],
    ]);
    expect(events.every((event) => event.syncStatus === "pending")).toBe(true);
  });
});

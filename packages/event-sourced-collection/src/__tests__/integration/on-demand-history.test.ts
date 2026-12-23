import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import type Database from "better-sqlite3";
import { describe, expect, it, vi } from "vite-plus/test";

import { createEventSourcedDB } from "../../core/create-event-sourced-db";
import type { CreateCollectionFn } from "../../core/persisted-collection";
import type { EventSourcedDBConfig } from "../../core/types";
import { createMockSyncBackend } from "../../testing";
import {
  createNodeTodoHandle,
  makeTodo,
  openTempSqlite,
  todoRows,
  type Todo,
  type TodoDefs,
} from "../helpers/node-db";

function openOn(
  sqlite: Database.Database,
  options: Partial<EventSourcedDBConfig<TodoDefs>> = {},
  eventHistory: "all" | "onDemand" = "onDemand",
  persistence = createNodeSQLitePersistence({ database: sqlite }),
) {
  return createEventSourcedDB<TodoDefs>({
    eventHistory,
    ...options,
    persistence,
    createCollection: createCollection as CreateCollectionFn,
    persistedCollectionOptions,
    collections: { todos: { getKey: (todo: Todo) => todo.id } },
  });
}

type NodePersistence = ReturnType<typeof createNodeSQLitePersistence>;

/** Delays every read of a query's rows, like a phone with a busy disk. */
function slowReads(persistence: NodePersistence): NodePersistence {
  const slowAdapters = new WeakMap<object, object>();
  const slowDown = <T extends object>(source: T): T =>
    new Proxy(source, {
      get(target, property) {
        const value: unknown = Reflect.get(target, property, target);
        if (property === "adapter" && typeof value === "object" && value !== null) {
          if (!slowAdapters.has(value)) slowAdapters.set(value, slowDown(value));
          return slowAdapters.get(value);
        }
        if (typeof value !== "function") return value;
        return (...args: unknown[]): unknown => {
          const call = (): unknown => Reflect.apply(value, target, args);
          if (property === "loadSubset") {
            return new Promise((resolve) => setTimeout(resolve, 30)).then(call);
          }
          const result = call();
          const isPersistence = String(property).startsWith("resolvePersistence");
          return isPersistence ? slowDown(result as object) : result;
        };
      },
    });
  return slowDown(persistence);
}

/** Reads what is stored, no matter what the on-demand database has in memory. */
async function readHistory(sqlite: Database.Database) {
  const db = await openOn(sqlite, {}, "all");
  const history = {
    outbox: [...db.collections.outbox.values()].sort((a, b) => a.localSeq - b.localSeq),
    inbox: [...db.collections.inbox.values()],
    rowversions: [...db.collections.rowversions.values()],
  };
  db.dispose();
  return history;
}

const rename = (title: string) => (draft: Todo) => {
  draft.title = title;
};

/** One device with three synced todos, closed again. */
async function deviceWithSyncedTodos(options: Partial<EventSourcedDBConfig<TodoDefs>> = {}) {
  const { sqlite } = openTempSqlite();
  const backend = createMockSyncBackend({ backendId: "backend" });
  const db = await openOn(sqlite, { sync: backend, clientId: "device", ...options });
  await db.collections.todos
    .insert([makeTodo("t1"), makeTodo("t2"), makeTodo("t3")])
    .when("settled");
  await db.sync();
  db.dispose();
  return { sqlite, backend };
}

describe("event history loaded on demand", () => {
  it("opens with only unfinished events in memory", async () => {
    const { sqlite, backend } = await deviceWithSyncedTodos();
    const first = await openOn(sqlite, { clientId: "device" });
    await first.collections.todos.insert(makeTodo("t4")).when("settled");
    first.dispose();

    const second = await openOn(sqlite, { sync: backend, clientId: "device" });
    expect([...second.collections.outbox.values()].map((event) => event.key)).toEqual(["t4"]);
    expect(second.collections.inbox.size).toBe(0);
    expect(second.collections.rowversions.size).toBe(0);
    expect(second.getSyncStatus().pendingCount).toBe(1);
    expect((await second.sync()).pushed).toBe(1);
  });

  it("recovers an interrupted write even when the store answers slowly", async () => {
    const { sqlite } = openTempSqlite();
    const first = await openOn(sqlite, { clientId: "device" });
    await first.collections.todos.insert(makeTodo("t1")).when("settled");
    const [event] = [...first.collections.outbox.keys()];
    // What a crash right after the domain write leaves behind.
    await first.collections.outbox
      .update(event!, (draft) => {
        draft.syncStatus = "prepared";
      })
      .when("settled");
    first.dispose();

    const persistence = createNodeSQLitePersistence({ database: sqlite });
    const second = await openOn(sqlite, { clientId: "device" }, "onDemand", slowReads(persistence));
    expect(second.collections.outbox.get(event!)?.syncStatus).toBe("pending");
  });

  it("bases an edit on the synced version of a row whose history is not loaded", async () => {
    const { sqlite, backend } = await deviceWithSyncedTodos();
    const db = await openOn(sqlite, { clientId: "device" });
    await db.collections.todos.update("t1", rename("Edited")).when("settled");

    const inserted = backend.events.find((event) => event.key === "t1");
    const update = [...db.collections.outbox.values()].find((event) => !event.sync);
    expect(update).toMatchObject({ key: "t1", type: "update", baseVersion: inserted!.eventId });
  });

  it("does not apply an old event over a newer row whose watermark is not loaded", async () => {
    const { sqlite, backend } = await deviceWithSyncedTodos();
    const first = await openOn(sqlite, { sync: backend, clientId: "device" });
    await first.collections.todos.update("t1", rename("Newest")).when("settled");
    await first.sync();
    first.dispose();

    // The overlap makes the server send the whole log again.
    const second = await openOn(sqlite, { sync: backend, clientId: "device", pullOverlap: 100 });
    const applied = await second.sync();
    expect(applied.pulled).toBe(0);
    expect(second.collections.todos.get("t1")?.title).toBe("Newest");
  });

  it("does not replay a resolved inbox event again", async () => {
    const { sqlite } = openTempSqlite();
    const backend = createMockSyncBackend();
    backend.seed({ collectionId: "todos", key: "remote", payload: makeTodo("remote") });
    const first = await openOn(sqlite, { sync: backend });
    expect((await first.sync()).pulled).toBe(1);
    first.dispose();

    const second = await openOn(sqlite, { sync: backend, pullOverlap: 100 });
    expect(await second.sync()).toMatchObject({ pulled: 0, skipped: 0 });
    second.dispose();
    expect((await readHistory(sqlite)).inbox).toHaveLength(1);
  });

  it("compact keeps a delete whose synced insert is not loaded", async () => {
    const { sqlite, backend } = await deviceWithSyncedTodos();
    const db = await openOn(sqlite, {
      sync: backend,
      clientId: "device",
      compactOnWrite: false,
    });
    await db.collections.todos.update("t1", rename("Edited")).when("settled");
    await db.collections.todos.delete("t1").when("settled");

    // Judged on loaded events alone, this row never reached the server and
    // both events could be dropped. The server would then keep the row.
    await db.compact();
    await db.sync();
    expect(backend.events.at(-1)).toMatchObject({ key: "t1", type: "delete" });
  });

  it("gives new events a later localSeq than history that is not loaded", async () => {
    const { sqlite } = await deviceWithSyncedTodos();
    const db = await openOn(sqlite, { clientId: "device" });
    await db.collections.todos.insert(makeTodo("t4")).when("settled");
    db.dispose();

    const { outbox } = await readHistory(sqlite);
    expect(outbox.at(-1)?.key).toBe("t4");
    expect(new Set(outbox.map((event) => event.localSeq)).size).toBe(4);
  });

  it("keeps numbering forward when the device clock was set back", async () => {
    const { sqlite, backend } = await deviceWithSyncedTodos();
    const first = await openOn(sqlite, { sync: backend, clientId: "device" });
    await first.collections.todos.insert(makeTodo("t4")).when("settled");
    await first.sync();
    first.dispose();

    const clock = vi.spyOn(Date, "now").mockReturnValue(1_000);
    try {
      const second = await openOn(sqlite, { clientId: "device" });
      await second.collections.todos.insert(makeTodo("t5")).when("settled");
      second.dispose();
    } finally {
      clock.mockRestore();
    }
    expect((await readHistory(sqlite)).outbox.at(-1)?.key).toBe("t5");
  });

  it("uploads unloaded history to a replaced backend", async () => {
    const { sqlite } = await deviceWithSyncedTodos();
    const replacement = createMockSyncBackend({ backendId: "replacement" });
    const db = await openOn(sqlite, {
      sync: replacement,
      clientId: "device",
      backendMismatch: "resetCursor",
    });
    // The first pull records nothing new; the changed identity starts the rebuild.
    await db.sync();
    expect(replacement.events.map((event) => event.key)).toEqual(["t1", "t2", "t3"]);
    expect(todoRows(db.collections.todos)).toHaveLength(3);
  });

  it("prunes history that is not loaded", async () => {
    const { sqlite, backend } = await deviceWithSyncedTodos();
    const db = await openOn(sqlite, { sync: backend, clientId: "device" });
    const pruned = await db.pruneSyncedEvents({ keepLast: 1 });
    expect(pruned.outbox).toBe(2);
    db.dispose();
    expect((await readHistory(sqlite)).outbox).toHaveLength(1);
  });

  it("resetLocalReplica removes history that is not loaded", async () => {
    const { sqlite, backend } = await deviceWithSyncedTodos();
    const db = await openOn(sqlite, { sync: backend, clientId: "device" });
    await db.resetLocalReplica();
    db.dispose();
    expect(await readHistory(sqlite)).toEqual({ outbox: [], inbox: [], rowversions: [] });
  });

  it("finds the pull cursor of a database that never stored one", async () => {
    const { sqlite } = openTempSqlite();
    const backend = createMockSyncBackend();
    for (const id of ["a", "b"]) {
      backend.seed({ collectionId: "todos", key: id, payload: makeTodo(id) });
    }
    const first = await openOn(sqlite, { sync: backend });
    await first.sync();
    await first.collections.syncmeta
      .update("singleton", (draft) => {
        draft.pullCursor = 0;
      })
      .when("settled");
    first.dispose();

    const second = await openOn(sqlite, { sync: backend });
    expect(second.getSyncStatus().pullCursor).toBe(2);
  });

  it("restores the previous watermark when an edit is rejected as a conflict", async () => {
    const { sqlite } = await deviceWithSyncedTodos();
    const before = (await readHistory(sqlite)).rowversions.find((row) => row.key === "t1");
    const conflicting = createMockSyncBackend({
      backendId: "backend",
      rejectPush: () => ({ message: "stale", code: "CONFLICT", retryable: false }),
    });
    const db = await openOn(sqlite, {
      sync: { pushEvents: conflicting.push! },
      clientId: "device",
    });
    await db.collections.todos.update("t1", rename("Edited")).when("settled");
    expect((await db.sync()).deadLettered).toBe(1);
    db.dispose();

    const after = (await readHistory(sqlite)).rowversions.find((row) => row.key === "t1");
    expect(after?.version).toBe(before?.version);
  });

  it("reaches the engine through the platform helpers", async () => {
    const { sqlite } = await deviceWithSyncedTodos();
    const db = await createNodeTodoHandle(sqlite, { eventHistory: "onDemand" }).ensureDb();
    expect(db.collections.outbox.size).toBe(0);
    expect(db.collections.rowversions.size).toBe(0);
    expect(db.collections.todos.size).toBe(3);
  });
});

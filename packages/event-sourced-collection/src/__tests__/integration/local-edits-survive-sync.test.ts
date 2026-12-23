import { describe, expect, it } from "vite-plus/test";

import type { OutboundEvent, SyncTransport } from "../../core/types";
import { createMockSyncBackend } from "../../testing/mock-sync-backend";
import {
  makeTodo,
  openEventSourcedDb,
  openTempSqlite,
  openTodoDb,
  openTodoDbOnSqlite,
} from "../helpers/node-db";

type Task = { id: string; title: string; due?: string };
const taskCollections = { tasks: { getKey: (task: Task) => task.id } };

/** Refuses an edit that is not based on the newest version, as docs/usage.md shows. */
function createStrictBackend(isInvalid: (event: OutboundEvent) => boolean = () => false) {
  const backend: ReturnType<typeof createMockSyncBackend> = createMockSyncBackend({
    rejectPush: (event) => {
      if (isInvalid(event)) return { message: "Invalid", retryable: false };
      const head = backend.events.filter((stored) => stored.key === event.key).at(-1);
      if (!event.baseVersion || head?.eventId === event.baseVersion) return undefined;
      return { message: "Row changed since this edit", code: "CONFLICT", retryable: false };
    },
  });
  return backend;
}

describe("local edits survive a sync", () => {
  it("keeps an edit made while the row is being pushed", async () => {
    const backend = createMockSyncBackend();
    let editDuringPush = async () => {};
    const sync: SyncTransport = {
      pull: backend.pull,
      push: async (events, context) => {
        const answer = await backend.push!(events, context);
        await editDuringPush();
        editDuringPush = async () => {};
        return answer;
      },
    };
    const db = await openTodoDb({ sync });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "old")).when("settled");
    editDuringPush = async () => {
      await todos.update("a", (todo) => void (todo.title = "new")).when("settled");
    };

    await db.sync();
    expect(todos.get("a")?.title).toBe("new");

    await todos.update("a", (todo) => void (todo.done = true)).when("settled");
    await db.sync();
    expect(backend.events.at(-1)?.payload).toEqual({ id: "a", title: "new", done: true });
  });

  it("keeps a queued edit when the answer to an earlier push was lost", async () => {
    const backend = createMockSyncBackend();
    let loseAnswer = true;
    const sync: SyncTransport = {
      pull: backend.pull,
      push: async (events, context) => {
        const answer = await backend.push!(events, context);
        if (loseAnswer) throw new Error("connection reset");
        return answer;
      },
    };
    // One event per request, so the second edit is still queued.
    const db = await openTodoDb({
      sync,
      compactOnWrite: false,
      pushBatchSize: 1,
      retry: { baseDelayMs: 0 },
    });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "old")).when("settled");
    await todos.update("a", (todo) => void (todo.title = "new")).when("settled");

    await db.sync();
    expect(backend.events).toHaveLength(1);
    expect(todos.get("a")?.title).toBe("new");

    loseAnswer = false;
    await db.sync();
    expect(backend.events.at(-1)?.payload.title).toBe("new");
    expect(db.getSyncStatus().pendingCount).toBe(0);
  });

  it("keeps an edit when an older change from another device is read again", async () => {
    const backend = createMockSyncBackend();
    const other = await openTodoDb({ sync: backend });
    await other.collections.todos.insert(makeTodo("a", "from the laptop")).when("settled");
    await other.sync();
    let isPushRefused = false;
    const sync: SyncTransport = {
      pull: backend.pull,
      push: async (events, context) => {
        if (isPushRefused) throw new Error("server unreachable");
        return backend.push!(events, context);
      },
    };
    const db = await openTodoDb({ sync, pullOverlap: 5 });
    await db.sync();
    await db.pruneSyncedEvents();
    const { todos } = db.collections;
    await todos.update("a", (todo) => void (todo.title = "new")).when("settled");

    isPushRefused = true;
    await db.sync();

    expect(todos.get("a")?.title).toBe("new");
  });

  it("keeps an edit made during a push when the same sync pulls an older change", async () => {
    const backend = createMockSyncBackend();
    const other = await openTodoDb({ sync: backend });
    await other.collections.todos.insert(makeTodo("a", "from the laptop")).when("settled");
    await other.sync();
    let editDuringPush = async () => {};
    const sync: SyncTransport = {
      pull: backend.pull,
      push: async (events, context) => {
        const answer = await backend.push!(events, context);
        await editDuringPush();
        editDuringPush = async () => {};
        return answer;
      },
    };
    const db = await openTodoDb({ sync });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "old")).when("settled");
    editDuringPush = async () => {
      await todos.update("a", (todo) => void (todo.title = "new")).when("settled");
    };

    await db.sync();

    expect(todos.get("a")?.title).toBe("new");
  });

  it("sends the second row of an insert when the first is deleted and added again", async () => {
    const backend = createMockSyncBackend();
    const db = await openTodoDb({ sync: backend });
    const { todos } = db.collections;
    await todos.insert([makeTodo("a"), makeTodo("b")]).when("settled");
    await todos.delete("a").when("settled");
    await todos.insert(makeTodo("a", "again")).when("settled");
    await todos.update("a", (todo) => void (todo.title = "edited")).when("settled");

    await db.sync();

    expect(new Set(backend.events.map((event) => event.key))).toEqual(new Set(["a", "b"]));
    expect(backend.events.filter((event) => event.key === "a").at(-1)?.payload.title).toBe(
      "edited",
    );
  });
});

describe("rows edited together", () => {
  it("still reach the server together after compact() merged one of them", async () => {
    const backend = createMockSyncBackend();
    const db = await openTodoDb({ sync: backend, compactOnWrite: false });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a")).when("settled");
    await todos.insert(makeTodo("b")).when("settled");
    await db.sync();
    await todos.update("a", (todo) => void (todo.title = "first")).when("settled");
    await todos
      .update(["a", "b"], (drafts) => {
        for (const draft of drafts) draft.title = "both";
      })
      .when("settled");
    await db.compact();
    await db.sync();

    const lastOf = (key: string) => backend.events.filter((event) => event.key === key).at(-1);
    expect(lastOf("a")?.payload.title).toBe("both");
    expect(lastOf("a")?.txId).toBe(lastOf("b")?.txId);
  });
});

describe("removed fields", () => {
  it("removes the field on other devices", async () => {
    const backend = createMockSyncBackend();
    const writer = await openEventSourcedDb({ sync: backend, collections: taskCollections });
    const reader = await openEventSourcedDb({ sync: backend, collections: taskCollections });
    await writer.collections.tasks
      .insert({ id: "a", title: "Call", due: "Friday" })
      .when("settled");
    await writer.sync();
    await reader.sync();
    expect(reader.collections.tasks.get("a")?.due).toBe("Friday");

    await writer.collections.tasks.update("a", (task) => void delete task.due).when("settled");
    await writer.sync();
    await reader.sync();

    expect(reader.collections.tasks.get("a")).toMatchObject({ title: "Call", due: undefined });
  });
});

describe("compact() after a row was removed", () => {
  it("still sends the delete when the row's sent events were pruned", async () => {
    const backend = createStrictBackend();
    const db = await openTodoDb({ sync: backend, conflictDetection: true });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "first")).when("settled");
    await db.sync();
    await db.pruneSyncedEvents();
    await todos.delete("a").when("settled");
    await db.compact();

    await db.sync();

    expect(backend.events.map((event) => event.type)).toEqual(["insert", "delete"]);
  });

  it.each(["all", "onDemand"] as const)(
    "sends one delete for an edited row of another device, history %s",
    async (eventHistory) => {
      const backend = createStrictBackend();
      const writer = await openTodoDb({ sync: backend });
      await writer.collections.todos.insert(makeTodo("a", "first")).when("settled");
      await writer.sync();
      const db = await openTodoDb({ sync: backend, conflictDetection: true, eventHistory });
      const { todos } = db.collections;
      await db.sync();
      await todos.update("a", (todo) => void (todo.title = "second")).when("settled");
      await todos.delete("a").when("settled");
      await db.compact();

      await db.sync();
      await writer.sync();

      expect(backend.events.map((event) => event.type)).toEqual(["insert", "delete"]);
      expect(backend.events.at(-1)?.payload.title).toBe("first");
      expect(writer.collections.todos.has("a")).toBe(false);
    },
  );

  it("sends nothing for a row that never left the device", async () => {
    const backend = createStrictBackend();
    const db = await openTodoDb({ sync: backend });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "first")).when("settled");
    await todos.delete("a").when("settled");
    await db.compact();

    await db.sync();

    expect(backend.events).toEqual([]);
  });
});

describe("conflict detection with one device", () => {
  it("never conflicts with itself after compact()", async () => {
    const backend = createStrictBackend();
    const db = await openTodoDb({ sync: backend, conflictDetection: true, compactOnWrite: false });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "first")).when("settled");
    await todos.delete("a").when("settled");
    await todos.insert(makeTodo("a", "second")).when("settled");
    await db.compact();
    await todos.update("a", (todo) => void (todo.title = "third")).when("settled");

    await db.sync();

    expect(db.collections.deadletter.size).toBe(0);
    expect(backend.events.at(-1)?.payload.title).toBe("third");
  });

  it("accepts the next edit after an edit was rejected for another reason", async () => {
    const backend = createStrictBackend((event) => event.payload.title === "too long");
    const db = await openTodoDb({ sync: backend, conflictDetection: true });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "first")).when("settled");
    await db.sync();
    await todos.update("a", (todo) => void (todo.title = "too long")).when("settled");
    await db.sync();
    expect(db.collections.deadletter.size).toBe(1);

    await todos.update("a", (todo) => void (todo.title = "short")).when("settled");
    await db.sync();

    expect(db.collections.deadletter.size).toBe(1);
    expect(backend.events.at(-1)?.payload.title).toBe("short");
  });

  it.each([true, false])(
    "accepts an edit made while the edit before it is rejected, compactOnWrite %s",
    async (compactOnWrite) => {
      const backend = createStrictBackend((event) => event.payload.title === "too long");
      let editDuringPush = async () => {};
      const sync: SyncTransport = {
        pull: backend.pull,
        push: async (events, context) => {
          const answer = await backend.push!(events, context);
          await editDuringPush();
          editDuringPush = async () => {};
          return answer;
        },
      };
      const db = await openTodoDb({ sync, conflictDetection: true, compactOnWrite });
      const { todos } = db.collections;
      await todos.insert(makeTodo("a", "first")).when("settled");
      await db.sync();
      await todos.update("a", (todo) => void (todo.title = "too long")).when("settled");
      editDuringPush = async () => {
        await todos.update("a", (todo) => void (todo.title = "short")).when("settled");
      };
      await db.sync();

      await db.sync();

      expect([...db.collections.deadletter.values()].map(({ reason }) => reason)).toEqual([
        "rejected",
      ]);
      expect(backend.events.at(-1)?.payload.title).toBe("short");
    },
  );

  it("accepts the edit queued right behind a rejected one", async () => {
    const backend = createStrictBackend((event) => event.payload.title === "too long");
    const db = await openTodoDb({ sync: backend, conflictDetection: true, compactOnWrite: false });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "first")).when("settled");
    await db.sync();
    await todos.update("a", (todo) => void (todo.title = "too long")).when("settled");
    await todos.update("a", (todo) => void (todo.title = "short")).when("settled");

    await db.sync();

    expect(db.collections.deadletter.size).toBe(1);
    expect(backend.events.at(-1)?.payload.title).toBe("short");
  });

  it("accepts the next edit after a rejected edit was retried with success", async () => {
    let maximumLength = 5;
    const backend = createStrictBackend(
      (event) => String(event.payload.title).length > maximumLength,
    );
    const db = await openTodoDb({ sync: backend, conflictDetection: true });
    const { todos } = db.collections;
    await todos.insert(makeTodo("a", "first")).when("settled");
    await db.sync();
    await todos.update("a", (todo) => void (todo.title = "too long")).when("settled");
    await db.sync();

    maximumLength = 100;
    await db.retryDeadLetter();
    expect(backend.events.at(-1)?.payload.title).toBe("too long");
    await todos.update("a", (todo) => void (todo.done = true)).when("settled");
    await db.sync();

    expect(db.collections.deadletter.size).toBe(0);
    expect(backend.events.at(-1)?.payload).toEqual({ id: "a", title: "too long", done: true });
  });

  it("restores one merged edit, not its parts, when the next merge was cut short", async () => {
    const { sqlite } = openTempSqlite();
    const first = await openTodoDbOnSqlite(sqlite, { conflictDetection: true });
    const { todos, outbox } = first.collections;
    await todos.insert(makeTodo("a", "first")).when("settled");
    await todos.delete("a").when("settled");
    await todos.insert(makeTodo("a", "second")).when("settled");
    await todos.update("a", (todo) => void (todo.title = "third")).when("settled");
    const queuedBefore = [...outbox.keys()].sort();
    // The outbox takes the fourth title, then saving the row itself fails.
    sqlite.exec(`CREATE TRIGGER stop_row BEFORE INSERT ON "${domainTable(sqlite)}"
      WHEN new.value LIKE '%fourth%' AND new.value NOT LIKE '%eventId%'
      BEGIN SELECT RAISE(ABORT, 'disk full'); END`);
    await todos
      .update("a", (todo) => void (todo.title = "fourth"))
      .when("settled")
      .catch(() => {});
    sqlite.exec("DROP TRIGGER stop_row");
    first.dispose();

    const backend = createStrictBackend();
    const reopened = await openTodoDbOnSqlite(sqlite, { conflictDetection: true, sync: backend });
    expect([...reopened.collections.outbox.keys()].sort()).toEqual(queuedBefore);
    await reopened.sync();
    expect(reopened.collections.deadletter.size).toBe(0);
    expect(backend.events.at(-1)?.payload.title).toBe("third");
  });
});

/** TanStack names its tables itself and lists them in a registry. */
function domainTable(sqlite: ReturnType<typeof openTempSqlite>["sqlite"]): string {
  return sqlite
    .prepare("SELECT table_name FROM collection_registry WHERE collection_id = 'todos'")
    .pluck()
    .get() as string;
}

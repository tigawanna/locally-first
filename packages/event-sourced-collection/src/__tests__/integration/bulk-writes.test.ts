import type { Collection } from "@tanstack/db";
import { describe, expect, it, vi } from "vite-plus/test";

import type { OutboxEntry } from "../../core/types";
import { createMockSyncBackend } from "../../testing";
import {
  createRejectingCollectionFactory,
  makeTodo,
  openTodoDb,
  todoRows,
} from "../helpers/node-db";

const todos = Array.from({ length: 50 }, (_, index) => makeTodo(`t${index}`));
const todoIds = todos.map((todo) => todo.id);

type InternalCollection = { utils: { acceptMutations: (...args: never[]) => unknown } };

/** Counts durable transactions the library itself commits on an internal collection. */
function spyOnCommits(collection: unknown) {
  return vi.spyOn((collection as InternalCollection).utils, "acceptMutations");
}

function outboxInOrder(outbox: unknown): OutboxEntry[] {
  return [...(outbox as Collection<OutboxEntry, string>).values()].sort(
    (a, b) => a.localSeq - b.localSeq,
  );
}

describe("writing many rows at once", () => {
  it("commits all outbox rows in one transaction and all row versions in another", async () => {
    const db = await openTodoDb();
    const outboxCommits = spyOnCommits(db.collections.outbox);
    const rowVersionCommits = spyOnCommits(db.collections.rowversions);

    await db.collections.todos.insert(todos).when("settled");

    expect(outboxCommits).toHaveBeenCalledTimes(1);
    expect(rowVersionCommits).toHaveBeenCalledTimes(1);
    const events = outboxInOrder(db.collections.outbox);
    expect(events.map((event) => event.key)).toEqual(todoIds);
    expect(events.map((event) => event.localSeq)).toEqual(todoIds.map((_, index) => index));
    expect(new Set(events.map((event) => event.txId)).size).toBe(1);
    for (const event of events) {
      expect(db.collections.rowversions.get(`todos::${event.key}`)?.version).toBe(event.eventId);
    }
  });

  it("folds a multi-row update into the unpushed inserts in one transaction", async () => {
    const db = await openTodoDb();
    await db.collections.todos.insert(todos).when("settled");
    const outboxCommits = spyOnCommits(db.collections.outbox);

    await db.collections.todos
      .update(todoIds, (drafts) => {
        for (const draft of drafts) draft.title = "Renamed";
      })
      .when("settled");

    expect(outboxCommits).toHaveBeenCalledTimes(1);
    const events = outboxInOrder(db.collections.outbox);
    expect(events).toHaveLength(todos.length);
    expect(events.every((event) => event.type === "insert")).toBe(true);
    expect(events.every((event) => event.payload.title === "Renamed")).toBe(true);
    expect(new Set(events.map((event) => event.txId)).size).toBe(1);
  });

  it("keeps a folded row in the multi-row transaction it came from", async () => {
    const db = await openTodoDb();
    await db.collections.todos.insert([makeTodo("a"), makeTodo("b")]).when("settled");
    const [first] = outboxInOrder(db.collections.outbox);

    await db.collections.todos
      .update("a", (draft) => {
        draft.done = true;
      })
      .when("settled");

    const events = outboxInOrder(db.collections.outbox);
    expect(events.map((event) => [event.key, event.localSeq, event.txId])).toEqual([
      ["a", 0, first!.txId],
      ["b", 1, first!.txId],
    ]);
  });
});

describe("pushing many events", () => {
  it("writes the outbox twice per batch: once before sending, once after", async () => {
    const backend = createMockSyncBackend();
    const db = await openTodoDb({ sync: backend, pushBatchSize: 25 });
    for (const todo of todos) await db.collections.todos.insert(todo).when("settled");
    await db.manualSync().catch(() => {});
    const more = Array.from({ length: 50 }, (_, index) => makeTodo(`more${index}`));
    for (const todo of more) await db.collections.todos.insert(todo).when("settled");

    const update = vi.spyOn(db.collections.outbox, "update");
    expect((await db.sync()).pushed).toBe(50);

    // One call by startup recovery of prepared rows, then two for each batch.
    expect(backend.pushBatchSizes.slice(-2)).toEqual([25, 25]);
    expect(update).toHaveBeenCalledTimes(1 + 2 * 2);
  });

  it("saves the result of a batch before the next one is sent", async () => {
    const backend = createMockSyncBackend();
    let syncedBeforeSecondBatch = -1;
    let calls = 0;
    const db = await openTodoDb({
      pushBatchSize: 25,
      sync: {
        pushEvents: async (events) => {
          calls++;
          if (calls === 2) {
            syncedBeforeSecondBatch = [...db.collections.outbox.values()].filter(
              (entry) => entry.sync,
            ).length;
          }
          return backend.push!(events);
        },
      },
    });
    for (const todo of todos) await db.collections.todos.insert(todo).when("settled");
    await db.sync();
    expect(syncedBeforeSecondBatch).toBe(25);
  });

  it("does not charge an attempt to batches that were never sent", async () => {
    let calls = 0;
    const backend = createMockSyncBackend();
    const serverError = Object.assign(new Error("unavailable"), { status: 503 });
    const db = await openTodoDb({
      pushBatchSize: 25,
      sync: {
        pushEvents: async (events) => {
          calls++;
          if (calls === 2) throw serverError;
          return backend.push!(events);
        },
      },
    });
    const three = Array.from({ length: 75 }, (_, index) => makeTodo(`t${index}`));
    for (const todo of three) await db.collections.todos.insert(todo).when("settled");
    expect((await db.sync()).pushed).toBe(25);

    const events = outboxInOrder(db.collections.outbox);
    expect(events.slice(0, 25).every((event) => event.sync)).toBe(true);
    expect(events.slice(25, 50).every((event) => event.attemptCount === 1)).toBe(true);
    expect(events.slice(25, 50).every((event) => event.syncStatus === "failed")).toBe(true);
    expect(events.slice(50).every((event) => event.attemptCount === 0)).toBe(true);
  });
});

describe("pulling many events", () => {
  it("applies a page in one write per collection", async () => {
    const backend = createMockSyncBackend();
    for (const todo of todos) backend.seed({ collectionId: "todos", key: todo.id, payload: todo });
    const db = await openTodoDb({ sync: backend });
    const domainCommits = spyOnCommits(db.collections.todos);
    const inboxCommits = spyOnCommits(db.collections.inbox);
    const rowVersionCommits = spyOnCommits(db.collections.rowversions);

    expect((await db.sync()).pulled).toBe(50);

    expect(domainCommits).toHaveBeenCalledTimes(1);
    expect(inboxCommits).toHaveBeenCalledTimes(1);
    expect(rowVersionCommits).toHaveBeenCalledTimes(1);
    expect(todoRows(db.collections.todos)).toHaveLength(50);
    expect([...db.collections.inbox.values()].every((entry) => entry.sync)).toBe(true);
  });

  it("applies repeated edits of one row in server order", async () => {
    const backend = createMockSyncBackend();
    const seed = (type: "insert" | "update" | "delete", key: string, title: string) =>
      backend.seed({ collectionId: "todos", type, key, payload: makeTodo(key, title) });
    seed("insert", "a", "1");
    seed("insert", "b", "1");
    seed("update", "a", "2");
    seed("delete", "b", "1");
    seed("insert", "b", "again");
    seed("update", "a", "3");
    const db = await openTodoDb({ sync: backend });

    expect((await db.sync()).pulled).toBe(6);
    expect(todoRows(db.collections.todos)).toEqual([makeTodo("a", "3"), makeTodo("b", "again")]);
  });

  it("isolates one row that cannot be applied from the rest of its page", async () => {
    const backend = createMockSyncBackend();
    for (const id of ["a", "bad", "c", "d"]) {
      backend.seed({ collectionId: "todos", key: id, payload: makeTodo(id) });
    }
    const db = await openTodoDb({
      sync: backend,
      retry: { maxAttempts: 2 },
      createCollection: createRejectingCollectionFactory((key) =>
        key === "bad" ? "cannot store" : undefined,
      ),
    });

    // First sync: stops at the bad row, so nothing after it is applied.
    const first = await db.sync();
    expect(first.pulled).toBe(1);
    expect(db.getSyncStatus().pullCursor).toBe(0);
    expect(todoRows(db.collections.todos)).toEqual([makeTodo("a")]);

    // Second sync: out of attempts, so the bad row is parked and the rest land.
    const second = await db.sync();
    expect(second.deadLettered).toBe(1);
    expect(second.pulled).toBe(2);
    expect(todoRows(db.collections.todos)).toEqual([makeTodo("a"), makeTodo("c"), makeTodo("d")]);
    expect([...db.collections.deadletter.values()].map((entry) => entry.key)).toEqual(["bad"]);
    expect(db.getSyncStatus().pullCursor).toBe(4);
  });
});

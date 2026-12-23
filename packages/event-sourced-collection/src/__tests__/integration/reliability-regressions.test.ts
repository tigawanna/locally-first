import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";
import { describe, expect, it } from "vite-plus/test";

import { createEventSourcedDB } from "../../core/create-event-sourced-db";
import type { PersistedCollectionOptionsFn } from "../../core/persisted-collection";
import type { OutboundEvent } from "../../core/types";
import { PullPageLimitError, toInboxEntry } from "../../internal/pull";
import { recordRowVersion } from "../../internal/replay";
import { createMockSyncBackend } from "../../testing/mock-sync-backend";
import {
  createNodeTodoHandle,
  createRejectingCollectionFactory,
  makeTodo,
  openEventSourcedDb,
  openTempSqlite,
  openTodoDb,
  openTodoDbOnSqlite,
  type TodoDefs,
} from "../helpers/node-db";

describe("reliability regressions", () => {
  it("rolls back every row and outbox event when a multi-row append fails", async () => {
    const db = await openTodoDb();
    const outbox = db.collections.outbox as unknown as {
      utils: { acceptMutations: (transaction: unknown) => Promise<void> };
    };
    outbox.utils.acceptMutations = async () => {
      throw new Error("disk full");
    };

    await expect(
      db.collections.todos.insert([makeTodo("t1"), makeTodo("t2")]).when("settled"),
    ).rejects.toThrow(/disk full/);

    expect(db.collections.todos.get("t1")).toBeUndefined();
    expect(db.collections.todos.get("t2")).toBeUndefined();
    expect(db.collections.outbox.state.size).toBe(0);
  });

  it("restores the prior outbox chain when a folded domain write rolls back", async () => {
    const backend = createMockSyncBackend();
    let failStateWrite = false;
    const failingPersistence = ((options: Parameters<PersistedCollectionOptionsFn>[0]) => {
      const original = options.onUpdate;
      return persistedCollectionOptions({
        ...options,
        onUpdate: async (params) => {
          await original?.(params);
          if (failStateWrite && options.id === "todos") throw new Error("state disk full");
        },
      });
    }) as PersistedCollectionOptionsFn;
    const db = await openEventSourcedDb<TodoDefs>({
      collections: { todos: { getKey: (todo: { id: string }) => todo.id } },
      compactOnWrite: true,
      persistedCollectionOptions: failingPersistence,
      sync: backend,
    });

    await db.collections.todos.insert(makeTodo("t1", "base")).when("settled");
    failStateWrite = true;
    await expect(
      db.collections.todos
        .update("t1", (draft) => {
          draft.title = "rolled-back";
        })
        .when("settled"),
    ).rejects.toThrow(/state disk full/);

    await db.sync();
    expect(db.collections.todos.get("t1")?.title).toBe("base");
    expect(backend.events.map((event) => event.payload.title)).toEqual(["base"]);
    expect(db.collections.outbox.state.size).toBe(1);
    expect([...db.collections.outbox.state.values()][0]?.sync).toBe(true);
  });

  it("keeps a prepared local event when a newer server event overwrote the row", async () => {
    const backend = createMockSyncBackend();
    const db = await openTodoDb({ sync: backend });
    await db.collections.todos.insert(makeTodo("t1", "base")).when("settled");
    await db.sync();
    await db.collections.todos
      .update("t1", (draft) => {
        draft.title = "local";
      })
      .when("settled");

    const remote = backend.seed({
      collectionId: "todos",
      key: "t1",
      payload: makeTodo("t1", "remote"),
    });
    await db.collections.inbox.insert(toInboxEntry(remote, false)).when("settled");
    await db.collections.todos.utils.acceptMutations({
      mutations: [
        {
          mutationId: remote.eventId,
          type: "insert",
          key: "t1",
          modified: remote.payload,
          original: remote.payload,
          changes: remote.payload,
          collection: db.collections.todos,
        },
      ],
    });
    await recordRowVersion(
      db.collections.rowversions,
      "todos",
      "t1",
      remote.eventId,
      remote.globalSeq,
    );

    await db.sync();

    expect(backend.events.at(-1)?.payload.title).toBe("local");
    expect(db.collections.todos.get("t1")?.title).toBe("local");
  });

  it("uses a fresh event id when another context folds an in-flight push", async () => {
    let release: () => void = () => {};
    const released = new Promise<void>((resolve) => {
      release = resolve;
    });
    let markStarted: () => void = () => {};
    const pushStarted = new Promise<void>((resolve) => {
      markStarted = resolve;
    });
    let firstPush = true;
    const backend = createMockSyncBackend();
    const sync = {
      push: async (events: ReadonlyArray<OutboundEvent>) => {
        if (firstPush) {
          firstPush = false;
          markStarted();
          await released;
        }
        return backend.push(events);
      },
      pull: backend.pull,
    };
    const { sqlite, filePath } = openTempSqlite();
    const a = await openTodoDbOnSqlite(sqlite, { clientId: "a", sync });
    await a.collections.todos.insert(makeTodo("t1", "base")).when("settled");
    const originalId = [...a.collections.outbox.state.keys()][0]!;
    const b = await openTodoDbOnSqlite(new Database(filePath), { clientId: "b", sync });

    const syncing = a.sync();
    await pushStarted;
    await b.collections.todos
      .update("t1", (draft) => {
        draft.title = "new";
      })
      .when("settled");
    const foldedId = [...b.collections.outbox.state.keys()][0]!;
    expect(foldedId).not.toBe(originalId);

    release();
    await syncing;
    await b.sync();
    await a.sync();

    expect(backend.events.map((event) => event.payload.title)).toEqual(["base", "new"]);
    expect(a.collections.todos.get("t1")?.title).toBe("new");
    expect(b.collections.todos.get("t1")?.title).toBe("new");
  });

  it("does not let a newer update overtake a retryable failure", async () => {
    const backend = createMockSyncBackend({
      rejectPush: (event, attempt) =>
        event.payload.title === "v2" && attempt === 1
          ? { message: "temporary", retryable: true }
          : undefined,
    });
    const db = await openTodoDb({
      compactOnWrite: false,
      pushBatchSize: 1,
      retry: { baseDelayMs: 0 },
      sync: backend,
    });

    await db.collections.todos.insert(makeTodo("t1", "base")).when("settled");
    await db.sync();
    await db.collections.todos
      .update("t1", (draft) => {
        draft.title = "v2";
      })
      .when("settled");
    await db.collections.todos
      .update("t1", (draft) => {
        draft.title = "v3";
      })
      .when("settled");

    await db.sync();
    expect(backend.events.map((event) => event.payload.title)).toEqual(["base"]);

    await db.sync();
    expect(backend.events.map((event) => event.payload.title)).toEqual(["base", "v2", "v3"]);
    expect(db.collections.todos.get("t1")?.title).toBe("v3");
  });

  it("does not spend retry attempts on transport outages", async () => {
    const backend = createMockSyncBackend();
    backend.failNextPushes(20, "offline");
    const db = await openTodoDb({
      retry: { maxAttempts: 2, baseDelayMs: 0 },
      sync: backend,
    });
    await db.collections.todos.insert(makeTodo("t1")).when("settled");

    for (let round = 0; round < 5; round++) await db.sync();

    expect(db.collections.deadletter.state.size).toBe(0);
    expect([...db.collections.outbox.state.values()][0]).toMatchObject({
      sync: false,
      syncStatus: "failed",
      attemptCount: 0,
      retryable: true,
    });
  });

  it("discards a stale outbound dead letter instead of overwriting newer state", async () => {
    const backend = createMockSyncBackend({
      rejectPush: (event) =>
        event.payload.title === "old"
          ? { message: "rejected", code: "REJECTED", retryable: false }
          : undefined,
    });
    const db = await openTodoDb({ compactOnWrite: false, sync: backend });

    await db.collections.todos.insert(makeTodo("t1", "base")).when("settled");
    await db.sync();
    await db.collections.todos
      .update("t1", (draft) => {
        draft.title = "old";
      })
      .when("settled");
    await db.sync();
    const deadLetterId = [...db.collections.deadletter.state.keys()][0]!;

    await db.collections.todos
      .update("t1", (draft) => {
        draft.title = "new";
      })
      .when("settled");
    await db.sync();

    expect(await db.retryDeadLetter(deadLetterId)).toBe(1);
    expect(backend.events.map((event) => event.payload.title)).toEqual(["base", "new"]);
    expect(db.collections.todos.get("t1")?.title).toBe("new");
  });

  it("removes rows that existed only in a replaced backend", async () => {
    const backend = createMockSyncBackend({ backendId: "one" });
    backend.seed({ collectionId: "todos", key: "remote", payload: makeTodo("remote") });
    const db = await openTodoDb({ sync: backend, backendMismatch: "resetCursor" });
    await db.sync();
    expect(db.collections.todos.get("remote")).toBeDefined();

    backend.reset();
    backend.setBackendId("two");
    await db.sync();

    expect(db.collections.todos.get("remote")).toBeUndefined();
    expect(db.getSyncStatus().backendId).toBe("two");
    expect(db.getSyncStatus().pullCursor).toBe(0);
  });

  it("never re-uploads retained history for a collection now marked local-only", async () => {
    const backend = createMockSyncBackend({ backendId: "one" });
    const { sqlite, filePath } = openTempSqlite();
    const first = await openTodoDbOnSqlite(sqlite, { sync: backend });
    await first.collections.todos.insert(makeTodo("t1")).when("settled");
    await first.sync();
    first.dispose();
    sqlite.close();

    backend.reset();
    backend.setBackendId("two");
    const second = await createEventSourcedDB({
      persistence: createNodeSQLitePersistence({ database: new Database(filePath) }),
      createCollection,
      persistedCollectionOptions,
      collections: { todos: { getKey: (todo: { id: string }) => todo.id, localOnly: true } },
      sync: backend,
      backendMismatch: "resetCursor",
    });
    try {
      await second.sync();
      expect(backend.events).toHaveLength(0);
      expect(second.collections.todos.get("t1")).toBeDefined();
    } finally {
      second.dispose();
    }
  });

  it("forwards sendPrevious and compactOnWrite through the Node helper", async () => {
    const pushed: OutboundEvent[] = [];
    const { sqlite } = openTempSqlite();
    const handle = createNodeTodoHandle(sqlite, {
      sendPrevious: true,
      compactOnWrite: false,
      sync: {
        push: async (events) => {
          pushed.push(...events);
          return {
            confirmed: events.map((event, index) => ({
              eventId: event.eventId,
              globalSeq: index + 1,
            })),
          };
        },
        pull: async () => ({ events: [], cursor: "0", hasMore: false }),
      },
    });

    const db = await handle.ensureDb();
    await db.collections.todos.insert(makeTodo("t1", "before")).when("settled");
    await db.collections.todos
      .update("t1", (draft) => {
        draft.title = "after";
      })
      .when("settled");
    await db.sync();

    expect(pushed.map((event) => event.type)).toEqual(["insert", "update"]);
    expect(pushed.find((event) => event.type === "update")?.previous).toMatchObject({
      title: "before",
    });
  });

  it("persists the engine-owned sync preference across reopen", async () => {
    const { sqlite, filePath } = openTempSqlite();
    const first = await openTodoDbOnSqlite(sqlite);
    await first.setSyncEnabled(false);
    first.dispose();
    sqlite.close();

    const second = await openTodoDbOnSqlite(new Database(filePath));
    expect(second.getSyncEnabled()).toBe(false);
    const seen: boolean[] = [];
    const unsubscribe = second.subscribeSyncEnabled((enabled) => seen.push(enabled));
    await second.setSyncEnabled(true);
    unsubscribe();
    expect(seen).toEqual([false, true]);
  });

  it("counts dead letters produced by manual inbox replay", async () => {
    const backend = createMockSyncBackend();
    const poison = backend.seed({
      collectionId: "todos",
      key: "bad",
      payload: makeTodo("bad"),
    });
    const db = await openTodoDb({
      syncEnabled: false,
      retry: { maxAttempts: 1 },
      createCollection: createRejectingCollectionFactory(() => "constraint violation"),
    });
    await db.collections.inbox.insert(toInboxEntry(poison, false)).when("settled");

    const result = await db.manualSync();

    expect(result.deadLettered).toBe(1);
    expect(db.collections.deadletter.state.size).toBe(1);
  });

  it("aborts an in-flight transport call", async () => {
    let started: () => void = () => {};
    const pushStarted = new Promise<void>((resolve) => {
      started = resolve;
    });
    const db = await openTodoDb({
      sync: {
        push: async (_events, context) => {
          started();
          await new Promise<void>((_resolve, reject) => {
            context?.signal?.addEventListener("abort", () => reject(context.signal?.reason), {
              once: true,
            });
          });
          return { confirmed: [] };
        },
        pull: async () => ({ events: [], cursor: "0", hasMore: false }),
      },
    });
    await db.collections.todos.insert(makeTodo("t1")).when("settled");

    const controller = new AbortController();
    const syncing = db.sync({ signal: controller.signal });
    await pushStarted;
    controller.abort();
    const result = await syncing;

    expect(result.errors[0]?.name).toBe("AbortError");
  });

  it("stops a misbehaving pull at maxPullPages", async () => {
    const backend = createMockSyncBackend({ pageSize: 1 });
    backend.seed({ collectionId: "todos", key: "t1", payload: makeTodo("t1") });
    backend.seed({ collectionId: "todos", key: "t2", payload: makeTodo("t2") });
    backend.seed({ collectionId: "todos", key: "t3", payload: makeTodo("t3") });
    const db = await openTodoDb({ sync: backend, maxPullPages: 2 });

    const result = await db.sync();

    expect(result.errors[0]).toBeInstanceOf(PullPageLimitError);
    expect(db.getSyncStatus().pullCursor).toBe(2);
  });
});

import { describe, expect, it, vi } from "vite-plus/test";

import { normalizePushResponse } from "../../core/sync";
import type { EventSourcedDBConfig, PullResponse, SyncTransport } from "../../core/types";
import { BackendMismatchError } from "../../internal/backend-identity";
import { createMockSyncBackend, type MockSyncBackend } from "../../testing/mock-sync-backend";
import {
  makeTodo,
  openTempSqlite,
  openTodoDbOnSqlite,
  todoRows,
  type TodoDefs,
} from "../helpers/node-db";

function rowIds(db: { collections: { todos: Parameters<typeof todoRows>[0] } }): string[] {
  return todoRows(db.collections.todos).map((row) => row.id);
}

function pushedKeys(backend: MockSyncBackend): Array<string | number> {
  return backend.events.map((event) => event.key);
}

/** A device that has synced with a server on the local network and can be pointed elsewhere. */
async function deviceOnLocalNetwork(options: Partial<EventSourcedDBConfig<TodoDefs>> = {}) {
  const local = createMockSyncBackend({ backendId: "local" });
  const remote = createMockSyncBackend({ backendId: "remote" });
  const route = { push: local, pull: local };
  const sync: SyncTransport = {
    push: (events, context) => route.push.push(events, context),
    pull: (since, context) => route.pull.pull(since, context),
  };
  const { sqlite } = openTempSqlite();
  const db = await openTodoDbOnSqlite(sqlite, { sync, clientId: "device", ...options });

  local.seed({ collectionId: "todos", key: "theirs", payload: makeTodo("theirs") });
  await db.collections.todos.insert(makeTodo("mine")).when("settled");
  await db.sync();

  const pointAt = (backend: MockSyncBackend) => {
    route.push = backend;
    route.pull = backend;
  };
  return { db, sqlite, sync, local, remote, route, pointAt };
}

describe("the default policy when a device reaches a different server", () => {
  it("sends nothing, deletes nothing, and carries on when the known server is back", async () => {
    const { db, local, remote, pointAt } = await deviceOnLocalNetwork();
    remote.seed({ collectionId: "todos", key: "stranger", payload: makeTodo("stranger") });
    const cursor = db.getSyncStatus().pullCursor;

    pointAt(remote);
    await db.collections.todos.insert(makeTodo("offline")).when("settled");
    await db.collections.todos
      .update("mine", (draft) => {
        draft.title = "Edited";
      })
      .when("settled");
    for (let attempt = 0; attempt < 3; attempt++) {
      const result = await db.sync();
      expect(result.errors).toHaveLength(1);
      expect(result.errors[0]).toBeInstanceOf(BackendMismatchError);
    }

    expect(pushedKeys(remote)).toEqual(["stranger"]);
    expect(rowIds(db)).toEqual(["mine", "offline", "theirs"]);
    expect(db.getSyncStatus()).toMatchObject({
      pendingCount: 2,
      deadLetterCount: 0,
      pullCursor: cursor,
      backendId: "local",
    });
    const queued = db.collections.outbox.toArray.filter((entry) => !entry.sync);
    expect(queued.map((entry) => entry.attemptCount)).toEqual([0, 0]);

    pointAt(local);
    const back = await db.sync();
    expect(back.errors).toEqual([]);
    expect(pushedKeys(local)).toEqual(["theirs", "mine", "offline", "mine"]);
    expect(db.getSyncStatus().pendingCount).toBe(0);
  });

  it("keeps a removed row's delete queued for the known server", async () => {
    const { db, local, remote, pointAt } = await deviceOnLocalNetwork();
    pointAt(remote);
    await db.collections.todos.delete("theirs").when("settled");
    await db.sync();
    expect(remote.events).toEqual([]);

    pointAt(local);
    await db.sync();
    expect(local.events.at(-1)).toMatchObject({ key: "theirs", type: "delete" });
  });

  it("does not send a retried dead letter to the wrong server", async () => {
    let rejecting = true;
    const local = createMockSyncBackend({
      backendId: "local",
      rejectPush: () => (rejecting ? { message: "not now", retryable: false } : undefined),
    });
    const remote = createMockSyncBackend({ backendId: "remote" });
    let current = local;
    const db = await openTodoDbOnSqlite(openTempSqlite().sqlite, {
      sync: {
        push: (events) => current.push(events),
        pull: (since) => current.pull(since),
      },
    });
    await db.collections.todos.insert(makeTodo("rejected")).when("settled");
    await db.sync();
    expect(db.getSyncStatus().deadLetterCount).toBe(1);

    current = remote;
    await expect(db.retryDeadLetter()).rejects.toBeInstanceOf(BackendMismatchError);
    expect(remote.events).toEqual([]);
    expect(db.getSyncStatus().deadLetterCount).toBe(1);

    current = local;
    rejecting = false;
    await db.retryDeadLetter();
    expect(pushedKeys(local)).toEqual(["rejected"]);
    expect(db.getSyncStatus().deadLetterCount).toBe(0);
  });

  it("protects the queue across a restart", async () => {
    const { db, sqlite, sync, local, remote, pointAt } = await deviceOnLocalNetwork();
    pointAt(remote);
    await db.collections.todos.insert(makeTodo("offline")).when("settled");
    db.dispose();

    const reopened = await openTodoDbOnSqlite(sqlite, { sync, clientId: "device" });
    expect((await reopened.manualSync()).errors[0]).toBeInstanceOf(BackendMismatchError);
    expect(remote.events).toEqual([]);

    pointAt(local);
    await reopened.manualSync();
    expect(pushedKeys(local)).toEqual(["theirs", "mine", "offline"]);
  });

  it("refuses a server that does not say which one it is", async () => {
    const { db, pointAt } = await deviceOnLocalNetwork();
    const unnamed = createMockSyncBackend();
    unnamed.seed({ collectionId: "todos", key: "stranger", payload: makeTodo("stranger") });
    pointAt(unnamed);
    await db.collections.todos.insert(makeTodo("offline")).when("settled");

    const result = await db.sync();
    expect(result.errors[0]).toMatchObject({ expected: "local", received: null });
    expect(pushedKeys(unnamed)).toEqual(["stranger"]);
    expect(rowIds(db)).toEqual(["mine", "offline", "theirs"]);
  });

  it("records the server before the first push, so a failed first pull cannot hide it", async () => {
    const local = createMockSyncBackend({ backendId: "local" });
    const remote = createMockSyncBackend({ backendId: "remote" });
    let current = local;
    let pulls = 0;
    const db = await openTodoDbOnSqlite(openTempSqlite().sqlite, {
      sync: {
        push: (events) => current.push(events),
        pull: async (since) => {
          pulls++;
          if (pulls === 2) throw new Error("connection lost after the push");
          return current.pull(since);
        },
      },
    });
    await db.collections.todos.insert(makeTodo("first")).when("settled");
    await db.sync();
    expect(pushedKeys(local)).toEqual(["first"]);
    expect(db.getSyncStatus().backendId).toBe("local");

    current = remote;
    expect((await db.sync()).errors[0]).toBeInstanceOf(BackendMismatchError);
  });
});

describe("a transport that changes servers in the middle of a sync", () => {
  it("keeps events queued when the push answer names another server", async () => {
    const { db, local, remote, route } = await deviceOnLocalNetwork({
      retry: { baseDelayMs: 1 },
    });
    // Pulls still reach the known server, so only the push answer gives it away.
    route.push = {
      ...remote,
      push: async (events) => ({
        ...normalizePushResponse(await remote.push(events)),
        backendId: "remote",
      }),
    } as MockSyncBackend;
    await db.collections.todos.insert(makeTodo("offline")).when("settled");
    const result = await db.sync();
    expect(result.pushed).toBe(0);
    expect(result.errors[0]).toBeInstanceOf(BackendMismatchError);
    expect(db.getSyncStatus().pendingCount).toBe(1);

    route.push = local;
    await vi.waitFor(async () => {
      await db.sync();
      expect(db.getSyncStatus().pendingCount).toBe(0);
    });
    expect(pushedKeys(local)).toEqual(["theirs", "mine", "offline"]);
  });

  it("does not apply a later page from another server", async () => {
    const page = (globalSeq: number, backendId: string, hasMore: boolean): PullResponse => ({
      events: [
        {
          globalSeq,
          eventId: `${backendId}-${globalSeq}`,
          collectionId: "todos",
          type: "insert",
          key: `${backendId}-${globalSeq}`,
          payload: makeTodo(`${backendId}-${globalSeq}`),
          timestamp: 1,
          cursor: String(globalSeq),
        },
      ],
      cursor: String(globalSeq),
      hasMore,
      backendId,
    });
    const db = await openTodoDbOnSqlite(openTempSqlite().sqlite, {
      sync: {
        push: async () => ({ confirmed: [] }),
        pull: async (since) => (since === 0 ? page(1, "local", true) : page(2, "remote", false)),
      },
    });
    const result = await db.sync();
    expect(result.errors[0]).toBeInstanceOf(BackendMismatchError);
    expect(rowIds(db)).toEqual(["local-1"]);
    expect(db.getSyncStatus().pullCursor).toBe(1);
  });
});

describe("the cost of checking the server", () => {
  it("adds one pull when there is something to push, and none otherwise", async () => {
    const { db, local } = await deviceOnLocalNetwork();
    const pullsAfterSetup = local.pullCalls;
    await db.sync();
    expect(local.pullCalls - pullsAfterSetup).toBe(1);
    await db.collections.todos.insert(makeTodo("more")).when("settled");
    await db.sync();
    expect(local.pullCalls - pullsAfterSetup).toBe(3);
  });

  it("stops asking a server that never names itself", async () => {
    const unnamed = createMockSyncBackend();
    const db = await openTodoDbOnSqlite(openTempSqlite().sqlite, { sync: unnamed });
    for (const id of ["t1", "t2", "t3"]) {
      await db.collections.todos.insert(makeTodo(id)).when("settled");
      await db.sync();
    }
    expect(pushedKeys(unnamed)).toEqual(["t1", "t2", "t3"]);
    expect(unnamed.pullCalls).toBe(4);
  });
});

describe("accepting a different server on purpose", () => {
  it("reopening with resetCursor uploads this device's changes, queued ones included", async () => {
    const { db, sqlite, sync, remote, pointAt } = await deviceOnLocalNetwork();
    pointAt(remote);
    await db.collections.todos.insert(makeTodo("offline")).when("settled");
    await db.sync();
    db.dispose();

    const reopened = await openTodoDbOnSqlite(sqlite, {
      sync,
      clientId: "device",
      backendMismatch: "resetCursor",
    });
    await reopened.sync();
    expect(new Set(pushedKeys(remote))).toEqual(new Set(["mine", "offline"]));
    // What only the old server had is gone from this device: the documented cost.
    expect(rowIds(reopened)).toEqual(["mine", "offline"]);
  });
});

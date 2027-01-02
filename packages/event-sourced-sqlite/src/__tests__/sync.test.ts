import fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";

import { BackendMismatchError, SyncBusyError, SyncLockLostError } from "../errors";
import type { OutboundEvent, SyncTransport } from "../types";
import {
  connect,
  createConflictCheckingBackend,
  createFile,
  createMockSyncBackend,
  openDevice,
  type TestDevice,
} from "./helpers";

function addTodo(device: TestDevice, id: string, title: string): void {
  device.run(`INSERT INTO todos(id, title) VALUES (?, ?)`, id, title);
}

function setTitle(device: TestDevice, id: string, title: string): void {
  device.run(`UPDATE todos SET title = ? WHERE id = ?`, title, id);
}

function titles(device: TestDevice): Record<string, unknown> {
  return Object.fromEntries(device.rows("todos").map((row) => [row.id, row.title]));
}

describe("push", () => {
  it("sends an edit that was made during a push afterwards", async () => {
    const backend = createMockSyncBackend();
    const sent: unknown[] = [];
    let editDuringPush: (() => void) | null = null;
    const device = await openDevice({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          sent.push(...events.map((event) => event.payload.title));
          editDuringPush?.();
          editDuringPush = null;
          return backend.push([...events]);
        },
      },
    });
    addTodo(device, "a", "one");
    editDuringPush = () => setTitle(device, "a", "two");
    await device.events.sync();
    await device.events.sync();
    expect(sent).toEqual(["one", "two"]);
    expect(titles(device)).toEqual({ a: "two" });
    expect(await device.queue()).toEqual([]);
  });

  it("ends although the app keeps writing", async () => {
    const backend = createMockSyncBackend();
    let edits = 0;
    const device = await openDevice({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          if (edits < 500) setTitle(device, "a", `edit ${++edits}`);
          return backend.push([...events]);
        },
      },
    });
    addTodo(device, "a", "one");
    await device.events.sync();
    expect(edits).toBeLessThan(5);
    await device.events.sync();
    expect(titles(device)).toEqual({ a: `edit ${edits}` });
  });

  it("sends what was written before a call, also when another sync runs", async () => {
    const backend = createMockSyncBackend();
    let edits = 0;
    let isWriting = true;
    const device = await openDevice({
      sync: {
        push: backend.push,
        pull: async (since) => {
          const page = await backend.pull(since);
          if (isWriting) addTodo(device, `k${++edits}`, "written during a sync");
          return page;
        },
      },
    });
    const running = device.events.sync();
    await running;
    // The app wrote more during the last round of that sync.
    expect(await device.events.pendingEvents()).not.toEqual([]);

    const scheduled = device.events.sync();
    const shared = device.events.sync();
    expect(device.events.sync()).toBe(shared);
    expect(device.events.sync({ waitMs: 0 })).toBe(shared);
    await scheduled;
    isWriting = false;
    await shared;
    expect(await device.events.pendingEvents()).toEqual([]);
  });

  it("runs a waiting call although the sync before it failed", async () => {
    const backend = createMockSyncBackend();
    let isDown = true;
    const device = await openDevice({
      sync: {
        push: backend.push,
        pull: async (since) => {
          if (!isDown) return backend.pull(since);
          isDown = false;
          throw new Error("server down");
        },
      },
    });
    const first = device.events.sync();
    const second = device.events.sync();
    await expect(first).rejects.toThrow("server down");
    await expect(second).resolves.toMatchObject({ pulled: 0 });
  });

  it("gives the app turns although the server answers at once", async () => {
    const backend = createMockSyncBackend();
    const sender = await openDevice({ sync: backend });
    sender.run(`WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 5000)
      INSERT INTO todos(id, title) SELECT 'k' || i, 'title' FROM n`);
    const receiver = await openDevice({ sync: backend });
    for (const device of [sender, receiver]) {
      let turns = 0;
      const timer = setInterval(() => turns++, 1);
      await device.events.sync();
      clearInterval(timer);
      expect(turns).toBeGreaterThan(5);
    }
  });

  it("creates different ids on devices without a random source", async () => {
    const devices = await Promise.all([openDevice(), openDevice(), openDevice()]);
    const ids = await Promise.all(
      devices.map(async ({ events }) => (await events.state()).clientId),
    );
    expect(new Set(ids).size).toBe(3);
    for (const id of ids) expect(id).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab]/);
  });

  it("sends only the newest of several edits, and every edit when told to", async () => {
    for (const foldPendingUpdates of [true, false]) {
      const backend = createMockSyncBackend();
      const device = await openDevice({ sync: backend, foldPendingUpdates });
      addTodo(device, "a", "one");
      setTitle(device, "a", "two");
      setTitle(device, "a", "three");
      await device.events.sync();
      expect(backend.events.map((event) => event.payload.title)).toEqual(
        foldPendingUpdates ? ["three"] : ["one", "two", "three"],
      );
    }
  });

  it("never puts two events of one row in one request", async () => {
    const batches: string[][] = [];
    const backend = createMockSyncBackend();
    const device = await openDevice({
      pushBatchSize: 2,
      sync: {
        pull: backend.pull,
        push: (events) => {
          batches.push(events.map((event) => `${event.type}:${event.key}`));
          return backend.push([...events]);
        },
      },
    });
    await device.events.transaction(() => {
      for (const id of ["a", "b", "c"]) addTodo(device, id, "1");
    });
    device.run(`DELETE FROM todos WHERE id = 'a'`);
    addTodo(device, "a", "2");
    await device.events.sync();
    expect(batches).toEqual([["insert:a", "insert:b", "insert:c"], ["delete:a"], ["insert:a"]]);
  });

  it("holds back later events of a row whose earlier event waits for a retry", async () => {
    let clock = 1_000;
    let isDown = true;
    const backend = createMockSyncBackend({
      rejectPush: (event) =>
        event.key === "a" && isDown ? { message: "busy", retryable: true } : undefined,
    });
    const device = await openDevice({ sync: backend, now: () => clock, retry: {} });
    addTodo(device, "a", "one");
    await device.events.sync();
    device.run(`DELETE FROM todos WHERE id = 'a'`);
    addTodo(device, "b", "other");
    await device.events.sync();
    expect(backend.events.map((event) => event.key)).toEqual(["b"]);

    isDown = false;
    clock += 60_000;
    await device.events.sync();
    expect(backend.events.map((event) => `${event.type}:${event.key}`)).toEqual([
      "insert:b",
      "insert:a",
      "delete:a",
    ]);
  });

  it("does not count an unreachable server as an attempt", async () => {
    const backend = createMockSyncBackend();
    const device = await openDevice({ sync: backend, retry: { maxAttempts: 1 } });
    addTodo(device, "a", "one");
    backend.failNextPushes(3);
    for (let attempt = 0; attempt < 3; attempt++) {
      expect((await device.events.sync()).pushError).toBeInstanceOf(Error);
    }
    expect(await device.events.sync()).toMatchObject({ pushed: 1, deadLettered: 0 });
  });

  it("splits a request the server calls too large", async () => {
    const backend = createMockSyncBackend();
    const device = await openDevice({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          if (events.length > 1 || events[0]!.key === "huge") {
            throw Object.assign(new Error("too large"), { status: 413 });
          }
          return backend.push([...events]);
        },
      },
    });
    for (const id of ["a", "huge", "b"]) addTodo(device, id, id);
    expect(await device.events.sync()).toMatchObject({ pushed: 2, deadLettered: 1 });
    expect(await device.events.deadLetters()).toMatchObject([
      { key: "huge", code: "PAYLOAD_TOO_LARGE" },
    ]);
  });

  it.each(["insert", "update", "delete"])("queues a refused %s again", async (type) => {
    let refuses = false;
    const backend = createMockSyncBackend({
      rejectPush: () => (refuses ? { message: "no" } : undefined),
    });
    const device = await openDevice({ sync: backend });
    if (type !== "insert") {
      addTodo(device, "a", "before");
      await device.events.sync();
    }
    refuses = true;
    if (type === "insert") addTodo(device, "a", "refused");
    else if (type === "update") setTitle(device, "a", "refused");
    else device.run(`DELETE FROM todos`);
    await device.events.sync();
    refuses = false;
    backend.seed({ collectionId: "todos", key: "a", payload: { id: "a", title: "remote" } });
    await device.events.sync();
    expect(titles(device)).toEqual({ a: "remote" });

    const [letter] = await device.events.deadLetters();
    await device.events.retryDeadLetter(letter!.eventId);
    expect(titles(device)).toEqual(type === "delete" ? {} : { a: "refused" });
    await device.events.sync();
    const newest = backend.events.at(-1)!;
    expect(newest.type).toBe(type === "delete" ? "delete" : "update");
    if (type !== "delete") expect(newest.payload.title).toBe("refused");
    expect(await device.events.deadLetters()).toEqual([]);
    expect(await device.queue()).toEqual([]);
  });

  it("shows the server's row once the edit on top of it was refused", async () => {
    const backend = createMockSyncBackend({ rejectPush: () => ({ message: "no" }) });
    const device = await openDevice({ sync: backend });
    addTodo(device, "a", "mine");
    backend.failNextPushes(1);
    backend.seed({
      collectionId: "todos",
      key: "a",
      payload: { id: "a", title: "theirs", done: false },
    });
    await device.events.sync();
    expect(titles(device)).toEqual({ a: "mine" });
    expect(await device.events.heldBackEvents()).toMatchObject([{ reason: "pendingLocal" }]);
    await device.events.sync();
    expect(titles(device)).toEqual({ a: "theirs" });
    expect(await device.events.heldBackEvents()).toEqual([]);
  });

  it("only learns the sequence when an older event of its own comes back", async () => {
    const backend = createMockSyncBackend();
    let losesAnswer = true;
    let mustEdit = false;
    const device = await openDevice({
      sync: {
        pull: async (since) => {
          // The edit happens after the push, before its echo arrives.
          if (mustEdit) setTitle(device, "a", "two");
          mustEdit = false;
          return backend.pull(since);
        },
        push: async (events) => {
          const answer = await backend.push([...events]);
          if (!losesAnswer) return answer;
          losesAnswer = false;
          mustEdit = true;
          throw new Error("lost answer");
        },
      },
    });
    addTodo(device, "a", "one");
    await device.events.sync();
    expect(titles(device)).toEqual({ a: "two" });
    await device.events.sync();
    expect(backend.events.map((event) => event.payload.title)).toEqual(["one", "two"]);
    expect(titles(device)).toEqual({ a: "two" });
  });
});

describe("a lost answer", () => {
  it("is made up for by the pull that follows", async () => {
    const backend = createMockSyncBackend();
    let pushCalls = 0;
    const device = await openDevice({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          pushCalls += 1;
          await backend.push([...events]);
          throw new Error("lost answer");
        },
      },
    });
    addTodo(device, "a", "one");
    await device.events.sync();
    expect(await device.queue()).toEqual([]);
    await device.events.sync();
    expect(pushCalls).toBe(1);
  });

  it("keeps the event that may have arrived apart from later edits", async () => {
    const backend = createConflictCheckingBackend();
    let isCutOff = false;
    const device = await openDevice({
      conflictDetection: true,
      sync: {
        pull: async (since) => {
          if (isCutOff) throw new Error("cut off");
          return backend.pull(since);
        },
        push: async (events) => {
          const answer = await backend.push([...events]);
          if (isCutOff) throw new Error("cut off");
          return answer;
        },
      },
    });
    addTodo(device, "a", "one");
    await device.events.sync();
    isCutOff = true;
    setTitle(device, "a", "two");
    await expect(device.events.sync()).rejects.toThrow("cut off");
    isCutOff = false;
    setTitle(device, "a", "three");
    setTitle(device, "a", "four");
    await device.events.sync();
    expect(backend.events.map((event) => event.payload.title)).toEqual(["one", "two", "four"]);
    expect(await device.events.deadLetters()).toEqual([]);
  });
});

describe("pull", () => {
  it("applies pages, keeps fields an event leaves out, and tells listeners", async () => {
    const backend = createMockSyncBackend({ pageSize: 2 });
    const device = await openDevice({ sync: backend });
    const heard: unknown[] = [];
    device.events.subscribe(({ origin, collections }) => {
      heard.push([origin, ...collections.get("todos")!]);
    });
    for (const id of ["a", "b", "c"]) {
      backend.seed({ collectionId: "todos", key: id, payload: { id, title: id, done: true } });
    }
    backend.seed({ collectionId: "todos", type: "update", key: "a", payload: { title: "new" } });
    expect(await device.events.sync()).toMatchObject({ pulled: 4, heldBack: 0 });
    expect(device.rows("todos")).toMatchObject([
      { id: "a", title: "new", done: 1 },
      { id: "b", title: "b", done: 1 },
      { id: "c", title: "c", done: 1 },
    ]);
    expect(heard).toEqual([
      ["remote", "a", "b"],
      ["remote", "c", "a"],
    ]);
  });

  it("sends on what SQLite deletes because of a pulled event", async () => {
    const backend = createMockSyncBackend();
    const device = await openDevice({ sync: backend });
    device.run(`INSERT INTO lists VALUES ('l1', 'Trip')`);
    device.run(`INSERT INTO todos(id, list_id, title) VALUES ('t1', 'l1', 'Pack')`);
    await device.events.sync();
    backend.seed({ collectionId: "lists", type: "delete", key: "l1", payload: { id: "l1" } });
    await device.events.sync();
    expect(device.rows("todos")).toEqual([]);
    expect(backend.events.map((event) => `${event.type}:${event.key}`)).toEqual([
      "insert:l1",
      "insert:t1",
      "delete:l1",
      "delete:t1",
    ]);
    expect(await device.queue()).toEqual([]);
  });

  it("accepts a child that arrives before its parent", async () => {
    for (const pageSize of [1, 100]) {
      const backend = createMockSyncBackend({ pageSize });
      const payload = { id: "t1", listId: "l1", title: "Pack", done: false };
      backend.seed({ collectionId: "todos", key: "t1", payload });
      backend.seed({ collectionId: "todos", key: "t2", payload: { ...payload, id: "t2" } });
      backend.seed({ collectionId: "lists", key: "l1", payload: { id: "l1", name: "Trip" } });
      const device = await openDevice({ sync: backend });
      await device.events.sync();
      expect(device.rows("todos")).toHaveLength(2);
      expect(await device.events.heldBackEvents()).toEqual([]);
      expect(await device.queue()).toEqual([]);
    }
  });

  it.each(["", "DEFERRABLE INITIALLY DEFERRED"])(
    "sets a refused row aside and applies the rest %s",
    async (deferred) => {
      const schema = `
        CREATE TABLE lists (id TEXT PRIMARY KEY, name TEXT UNIQUE);
        CREATE TABLE todos (id TEXT PRIMARY KEY, title TEXT NOT NULL,
          list_id TEXT REFERENCES lists(id) ${deferred});`;
      const backend = createMockSyncBackend();
      const device = await openDevice({ schema, sync: backend });
      device.run(`INSERT INTO lists VALUES ('mine', 'Trip')`);
      await device.events.sync();
      const seedList = (id: string, name: string) =>
        backend.seed({ collectionId: "lists", key: id, payload: { id, name } });
      const seedTodo = (id: string, title: string | null, listId: string | null) =>
        backend.seed({ collectionId: "todos", key: id, payload: { id, title, listId } });
      seedList("theirs", "Trip"); // The name is taken.
      seedTodo("orphan", "Pack", "theirs");
      seedTodo("untitled", null, null);
      seedTodo("fine", "Book", "mine");
      expect(await device.events.sync()).toMatchObject({ pulled: 4 });
      expect(titles(device)).toEqual({ fine: "Book" });
      const held = await device.events.heldBackEvents();
      expect(held.map(({ event, reason }) => `${reason}:${event.key}`)).toEqual([
        "constraint:theirs",
        "constraint:orphan",
        "constraint:untitled",
      ]);
      expect(held.map(({ message }) => message)).toEqual([
        expect.stringContaining("UNIQUE"),
        expect.stringContaining("FOREIGN KEY"),
        expect.stringContaining("NOT NULL"),
      ]);

      // Making room is enough. The rows appear with the next sync.
      device.run(`UPDATE lists SET name = 'My trip'`);
      seedTodo("untitled", "Titled", null);
      await device.events.sync();
      expect(titles(device)).toEqual({ fine: "Book", orphan: "Pack", untitled: "Titled" });
      expect(await device.events.heldBackEvents()).toEqual([]);
    },
  );

  it("keeps events of unknown tables and newer versions until the app is updated", async () => {
    const connection = connect();
    const backend = createMockSyncBackend();
    const todosOnly = { todos: { columns: { list_id: false } } } as const;
    const old = await openDevice({ connection, tables: todosOnly, sync: backend });
    backend.seed({ collectionId: "lists", key: "l1", payload: { id: "l1", name: "Trip" } });
    const newer = backend.seed({
      collectionId: "todos",
      key: "t1",
      payload: { id: "t1", title: "v2", done: false },
    });
    (newer as { schemaVersion: number }).schemaVersion = 2;
    await old.events.sync();
    expect((await old.events.heldBackEvents()).map(({ reason }) => reason)).toEqual([
      "unknownCollection",
      "newerSchema",
    ]);
    const updated = await openDevice({ connection, eventSchemaVersion: 2, sync: backend });
    expect(updated.rows("lists")).toHaveLength(1);
    expect(titles(updated)).toEqual({ t1: "v2" });
    expect(await updated.queue()).toEqual([]);
  });

  it("upcasts older events, and keeps one that cannot be upcast as a dead letter", async () => {
    const backend = createMockSyncBackend();
    backend.seed({ collectionId: "todos", key: "a", payload: { id: "a", name: "old" } });
    backend.seed({ collectionId: "todos", key: "b", payload: { id: "b" } });
    let accepts = false;
    const device = await openDevice({
      eventSchemaVersion: 2,
      sync: backend,
      upcast: ({ payload }) => {
        if (!accepts && payload.name === undefined) throw new Error("no name");
        return { id: payload.id, title: payload.name ?? "none", done: false } as never;
      },
    });
    expect(await device.events.sync()).toMatchObject({ applied: 1, deadLettered: 1 });
    accepts = true;
    const [letter] = await device.events.deadLetters();
    await device.events.retryDeadLetter(letter!.eventId);
    expect(titles(device)).toEqual({ a: "old", b: "none" });
  });

  it("prunes what the server cannot send again", async () => {
    const backend = createMockSyncBackend();
    const device = await openDevice({ sync: backend });
    addTodo(device, "a", "one");
    addTodo(device, "b", "one");
    await device.events.sync();
    device.run(`DELETE FROM todos WHERE id = 'a'`);
    await device.events.sync();
    expect(await device.events.prune()).toEqual({ events: 3, deletedRows: 1 });
    expect(await device.events.prune()).toEqual({ events: 0, deletedRows: 0 });
    await device.events.sync();
    expect(titles(device)).toEqual({ b: "one" });
  });
});

/** The app and a background task: two event logs, each with connections of its own. */
describe("two processes on one file", () => {
  async function openTwice(sync: SyncTransport, options: { syncLockExpiresAfterMs?: number } = {}) {
    const path = createFile();
    const app = await openDevice({ connection: connect(path), kind: "expo", sync, ...options });
    const task = await openDevice({ connection: connect(path), kind: "expo", sync, ...options });
    return { app, task };
  }

  it("never send an event twice, also when the app edits meanwhile", async () => {
    const backend = createMockSyncBackend();
    const sent: string[] = [];
    const { app, task } = await openTwice({
      pull: backend.pull,
      push: async (events) => {
        sent.push(...events.map((event) => event.eventId));
        await new Promise((resolve) => setTimeout(resolve, 15));
        return backend.push([...events]);
      },
    });
    for (let index = 0; index < 60; index++) addTodo(app, `t${index}`, "one");
    const syncs = [app.events.sync(), task.events.sync()];
    await new Promise((resolve) => setTimeout(resolve, 20));
    setTitle(app, "t0", "two");
    addTodo(app, "late", "one");
    await Promise.all(syncs);
    await task.events.sync();
    expect(new Set(sent).size).toBe(sent.length);
    expect(backend.events.filter((event) => event.key === "t0").map(({ type }) => type)).toEqual([
      "insert",
      "update",
    ]);
    expect(backend.events).toHaveLength(62);
    expect(await app.queue()).toEqual([]);
  });

  it("says so when the other one does not finish in time", async () => {
    const backend = createMockSyncBackend();
    let release = () => {};
    const { app, task } = await openTwice({
      push: backend.push,
      pull: async (since) => {
        await new Promise<void>((resolve) => (release = resolve));
        return backend.pull(since);
      },
    });
    const running = app.events.sync();
    await new Promise((resolve) => setTimeout(resolve, 20));
    await expect(task.events.sync({ waitMs: 0 })).rejects.toThrow(SyncBusyError);
    release();
    await running;
  });

  it("lets the next one continue when a sync was frozen, and stops the frozen one", async () => {
    const backend = createMockSyncBackend();
    let thaw = () => {};
    let mustFreeze = true;
    const { app, task } = await openTwice(
      {
        pull: backend.pull,
        push: async (events) => {
          const answer = await backend.push([...events]);
          if (mustFreeze) {
            mustFreeze = false;
            await new Promise<void>((resolve) => (thaw = resolve));
          }
          return answer;
        },
      },
      { syncLockExpiresAfterMs: 60 },
    );
    addTodo(app, "a", "one");
    const frozen = app.events.sync();
    await new Promise((resolve) => setTimeout(resolve, 20));
    // A suspended process does not run its timers either.
    connect(app.connection.name).exec(`UPDATE es_syncmeta SET lock_owner = 'gone', lock_until = 1`);
    expect(await task.events.sync()).toMatchObject({ pushed: 1 });
    thaw();
    await expect(frozen).rejects.toThrow(SyncLockLostError);
    expect(backend.events).toHaveLength(1);
    expect(await app.queue()).toEqual([]);
  });

  it("ignores a refusal that reaches a sync after another one took over", async () => {
    const backend = createMockSyncBackend();
    let thaw = () => {};
    let isFirstPush = true;
    const { app, task } = await openTwice({
      pull: backend.pull,
      push: async (events) => {
        if (!isFirstPush) return backend.push([...events]);
        isFirstPush = false;
        await new Promise<void>((resolve) => (thaw = resolve));
        return { confirmed: [], failed: [{ eventId: events[0]!.eventId, message: "outdated" }] };
      },
    });
    addTodo(app, "a", "one");
    const frozen = app.events.sync();
    await new Promise((resolve) => setTimeout(resolve, 20));
    connect(app.connection.name).exec(`UPDATE es_syncmeta SET lock_owner = 'gone', lock_until = 1`);
    await task.events.sync();
    thaw();
    await expect(frozen).rejects.toThrow(SyncLockLostError);
    expect(await app.events.deadLetters()).toEqual([]);
  });

  it("keep a long transaction of the app apart from a sync", async () => {
    const backend = createMockSyncBackend();
    const { app, task } = await openTwice(backend);
    backend.seed({ collectionId: "todos", key: "r", payload: { id: "r", title: "x", done: true } });
    let sync: Promise<unknown> = Promise.resolve();
    await app.events.transaction(async () => {
      addTodo(app, "a", "one");
      sync = task.events.sync();
      await new Promise((resolve) => setTimeout(resolve, 30));
      addTodo(app, "b", "one");
    });
    await sync;
    await app.events.sync();
    expect(titles(app)).toEqual({ a: "one", b: "one", r: "x" });
    const [first, second] = backend.events.slice(1);
    expect(first!.txId).toBe(second!.txId);
  });
});

describe("conflict detection", () => {
  it("no longer builds on an event the server refused", async () => {
    let refuses = true;
    const checking = createConflictCheckingBackend();
    const device = await openDevice({
      conflictDetection: true,
      foldPendingUpdates: false,
      sync: {
        pull: checking.pull,
        push: async (events) => {
          if (!refuses) return checking.push([...events]);
          refuses = false;
          return { confirmed: [], failed: [{ eventId: events[0]!.eventId, message: "bad title" }] };
        },
      },
    });
    addTodo(device, "a", "bad");
    setTitle(device, "a", "good");
    await device.events.sync();
    expect(await device.events.deadLetters()).toMatchObject([{ message: "bad title" }]);
    expect(checking.events.map((event) => event.payload.title)).toEqual(["good"]);
  });

  it("never lets one device conflict with itself", async () => {
    const step = fc.oneof(
      { weight: 3, arbitrary: fc.record({ key: fc.nat(1), value: fc.nat(99) }) },
      { weight: 1, arbitrary: fc.record({ deleteKey: fc.nat(1) }) },
      {
        weight: 2,
        arbitrary: fc.constantFrom("sync", "lost answer", "offline", "reopen", "prune"),
      },
    );
    await fc.assert(
      fc.asyncProperty(fc.array(step, { maxLength: 25 }), async (steps) => {
        const backend = createConflictCheckingBackend();
        let failure: string | null = null;
        const options = {
          conflictDetection: true,
          sync: {
            pull: backend.pull,
            push: async (events: ReadonlyArray<OutboundEvent>) => {
              const current = failure;
              failure = null;
              if (current === "offline") throw new Error("offline");
              const answer = await backend.push([...events]);
              if (current === "lost answer") throw new Error("lost answer");
              return answer;
            },
          },
        };
        let device = await openDevice(options);
        for (const action of steps) {
          if (action === "reopen") {
            device = await openDevice({ ...options, connection: device.connection });
          } else if (action === "prune") {
            await device.events.prune();
          } else if (typeof action === "string") {
            failure = action;
            await device.events.sync();
          } else if ("deleteKey" in action) {
            device.run(`DELETE FROM todos WHERE id = ?`, `k${action.deleteKey}`);
          } else {
            writeRank(device, `k${action.key}`, action.value);
          }
        }
        failure = null;
        await device.events.sync();
        expect(await device.events.deadLetters()).toEqual([]);
        expect(await device.queue()).toEqual([]);
      }),
      { numRuns: 300 },
    );
  }, 60_000);
});

function writeRank(device: TestDevice, id: string, rank: number): void {
  device.run(
    `INSERT INTO todos(id, title, rank) VALUES (?, ?, ?)
     ON CONFLICT(id) DO UPDATE SET rank = excluded.rank`,
    id,
    id,
    rank,
  );
}

describe("another server", () => {
  it("gets nothing under the default policy", async () => {
    const backend = createMockSyncBackend({ backendId: "home" });
    const device = await openDevice({ sync: backend });
    addTodo(device, "a", "one");
    await device.events.sync();
    setTitle(device, "a", "two");
    const pushCalls = backend.pushCalls;
    backend.setBackendId("elsewhere");
    await expect(device.events.sync()).rejects.toThrow(BackendMismatchError);
    expect(backend.pushCalls).toBe(pushCalls);
    expect(await device.queue()).toEqual(["update:a"]);

    backend.setBackendId("home");
    await device.events.sync();
    expect(await device.queue()).toEqual([]);
    expect(titles(device)).toEqual({ a: "two" });
  });

  it("gets every row of this device with resetCursor, and no row is lost", async () => {
    let backend = createMockSyncBackend({ backendId: "old" });
    const device = await openDevice({
      backendMismatch: "resetCursor",
      sync: { push: (events) => backend.push([...events]), pull: (since) => backend.pull(since) },
    });
    device.run(`INSERT INTO lists VALUES ('l1', 'Trip')`);
    device.run(`INSERT INTO todos(id, list_id, title) VALUES ('a', 'l1', 'one'), ('b', NULL, 'x')`);
    device.run(`DELETE FROM todos WHERE id = 'b'`);
    await device.events.sync();
    const remote = { id: "r", title: "from another device", done: false };
    backend.seed({ collectionId: "todos", key: "r", payload: remote });
    const shared = { id: "s", title: "old server", done: false };
    backend.seed({ collectionId: "todos", key: "s", payload: shared });
    await device.events.sync();
    await device.events.prune();

    const pruned = await device.events.state();
    backend = createMockSyncBackend({ backendId: "new" });
    const newer = { ...shared, title: "new server" };
    backend.seed({ collectionId: "todos", key: "s", payload: newer });
    setTitle(device, "a", "two");
    await device.events.sync();
    expect((await device.events.state()).clientId).not.toBe(pruned.clientId);
    expect(titles(device)).toEqual({ a: "two", r: "from another device", s: "new server" });
    expect(await device.queue()).toEqual([]);
    const other = await openDevice({ sync: backend });
    await other.events.sync();
    expect(other.rows("todos")).toEqual(device.rows("todos"));
    expect(other.rows("lists")).toEqual(device.rows("lists"));
  });
});

describe("convergence", () => {
  const step = fc.oneof(
    {
      weight: 3,
      arbitrary: fc.record({
        kind: fc.constantFrom("write", "write", "delete", "delete list", "pair"),
        device: fc.nat(2),
        key: fc.nat(3),
        value: fc.nat(99),
      }),
    },
    {
      weight: 2,
      arbitrary: fc.record({
        kind: fc.constantFrom("sync", "sync", "lost answer", "offline", "reopen", "prune"),
        device: fc.nat(2),
      }),
    },
  );

  // Every todo belongs to a list, so deletes cascade and children can arrive without parents.
  it("three devices end with the same rows, whatever fails on the way", async () => {
    await fc.assert(
      fc.asyncProperty(fc.array(step, { maxLength: 40 }), async (steps) => {
        const backend = createMockSyncBackend({ backendId: "one", pageSize: 3 });
        const failures: Array<string | null> = [null, null, null];
        const open = (index: number, connection = connect()) =>
          openDevice({
            connection,
            pushBatchSize: 2,
            pullOverlap: index,
            sync: {
              pull: backend.pull,
              push: async (events) => {
                const failure = failures[index];
                failures[index] = null;
                if (failure === "offline") throw new Error("offline");
                const answer = await backend.push([...events]);
                if (failure === "lost answer") throw new Error("lost answer");
                return answer;
              },
            },
          });
        const devices = [await open(0), await open(1), await open(2)];
        for (const action of steps) {
          const device = devices[action.device]!;
          if ("key" in action) {
            const id = `k${action.key}`;
            const list = `l${action.value % 2}`;
            const writeRow = () => {
              device.run(`INSERT OR IGNORE INTO lists VALUES (?, 'List')`, list);
              device.run(
                `INSERT INTO todos(id, list_id, title, rank) VALUES (?, ?, 'x', ?)
                 ON CONFLICT(id) DO UPDATE SET rank = excluded.rank, list_id = excluded.list_id`,
                id,
                list,
                action.value,
              );
            };
            if (action.kind === "delete") device.run(`DELETE FROM todos WHERE id = ?`, id);
            else if (action.kind === "delete list") {
              device.run(`DELETE FROM lists WHERE id = ?`, list);
            } else if (action.kind === "pair") await device.events.transaction(writeRow);
            else writeRow();
            continue;
          }
          if (action.kind === "reopen") {
            devices[action.device] = await open(action.device, device.connection);
          } else if (action.kind === "prune") {
            await device.events.prune();
          } else {
            failures[action.device] = action.kind;
            await device.events.sync();
          }
        }
        failures.fill(null);
        for (let round = 0; round < 4; round++) {
          for (const { events } of devices) await events.sync();
        }

        const expected = new Map<string, unknown>();
        const heldBack: unknown[] = [];
        for (const event of backend.events) {
          if (event.type === "delete") expected.delete(`${event.collectionId}/${event.key}`);
          else expected.set(`${event.collectionId}/${event.key}`, event.payload);
        }
        for (const device of devices) {
          expect(await device.queue()).toEqual([]);
          heldBack.push(
            (await device.events.heldBackEvents()).map(({ event }) => String(event.key)).sort(),
          );
          const held = new Set(heldBack.at(-1) as string[]);
          const stored = [
            ...device.rows("lists").map((row) => `lists/${row.id}`),
            ...device.rows("todos").map((row) => `todos/${row.id}`),
          ];
          const wanted = [...expected.keys()].filter((name) => !held.has(name.split("/")[1]!));
          expect(stored.sort()).toEqual(wanted.sort());
          for (const row of device.rows("todos")) {
            expect(expected.get(`todos/${row.id}`)).toMatchObject({
              rank: row.rank,
              listId: row.list_id,
            });
          }
        }
        expect(heldBack[1]).toEqual(heldBack[0]);
        expect(heldBack[2]).toEqual(heldBack[0]);
      }),
      { numRuns: 300 },
    );
  }, 60_000);
});

import fc from "fast-check";
import { describe, expect, it } from "vite-plus/test";

import {
  BackendMismatchError,
  RowAlreadyExistsError,
  RowNotFoundError,
  RowNotJsonError,
} from "../errors";
import type { OutboundEvent } from "../types";
import { createMockSyncBackend, createTestDevice, openTodoEngine, readTodos } from "./helpers";

describe("local writes", () => {
  it("commits the row and its event together", async () => {
    const { engine, device } = await openTodoEngine();
    await engine.insert("todos", { id: "a", title: "one" });
    expect(readTodos(device)).toEqual({ a: { id: "a", title: "one" } });
    expect(await engine.pendingEvents()).toMatchObject([{ type: "insert", key: "a" }]);
  });

  it("leaves nothing behind, whichever statement a write dies at", async () => {
    const { engine, device } = await openTodoEngine();
    await engine.insert("todos", { id: "a", title: "one" });
    const before = device.database.prepare("SELECT * FROM es_outbox").all();

    const statementsBefore = device.statements.length;
    await engine.mutate([
      { type: "update", collectionId: "todos", key: "a", changes: { title: "two" } },
      { type: "insert", collectionId: "todos", row: { id: "b", title: "new" } },
    ]);
    // Everything after BEGIN, COMMIT included.
    const statementCount = device.statements.length - statementsBefore - 1;
    expect(statementCount).toBeGreaterThan(4);

    for (let failAt = 1; failAt <= statementCount; failAt++) {
      const crashed = await openTodoEngine();
      await crashed.engine.insert("todos", { id: "a", title: "one" });
      let seen = -1;
      crashed.device.failWhen((sql) => {
        if (sql === "ROLLBACK") return false;
        seen += 1;
        return seen === failAt;
      });
      await expect(
        crashed.engine.mutate([
          { type: "update", collectionId: "todos", key: "a", changes: { title: "two" } },
          { type: "insert", collectionId: "todos", row: { id: "b", title: "new" } },
        ]),
      ).rejects.toThrow("simulated crash");
      crashed.device.failWhen(null);
      expect(readTodos(crashed.device)).toEqual({ a: { id: "a", title: "one" } });
      expect(crashed.device.database.prepare("SELECT * FROM es_outbox").all()).toHaveLength(
        before.length,
      );
      // The connection is usable again.
      await crashed.engine.insert("todos", { id: "c", title: "after" });
      expect(Object.keys(readTodos(crashed.device))).toEqual(["a", "c"]);
    }
  });

  it("refuses to insert over a stored row", async () => {
    const { engine, device } = await openTodoEngine();
    await engine.insert("todos", { id: "a", title: "one" });
    await expect(engine.insert("todos", { id: "a", title: "two" })).rejects.toThrow(
      RowAlreadyExistsError,
    );
    await engine.delete("todos", "a");
    await engine.insert("todos", { id: "a", title: "again" });
    expect(readTodos(device)).toEqual({ a: { id: "a", title: "again" } });
  });

  it("refuses to update a row that is gone, and values JSON would change", async () => {
    const { engine } = await openTodoEngine();
    await expect(engine.update("todos", "x", { title: "?" })).rejects.toThrow(RowNotFoundError);
    await expect(engine.insert("todos", { id: "a", at: new Date() })).rejects.toThrow(
      RowNotJsonError,
    );
    expect(await engine.pendingEvents()).toEqual([]);
  });

  it("keeps keys 1 and '1' apart", async () => {
    const { engine } = await openTodoEngine();
    await engine.insert("todos", [
      { id: 1, title: "number" },
      { id: "1", title: "string" },
    ]);
    expect(await engine.get("todos", 1)).toMatchObject({ title: "number" });
    expect(await engine.get("todos", "1")).toMatchObject({ title: "string" });
  });

  it("removes a field that is set to undefined", async () => {
    const { engine } = await openTodoEngine();
    await engine.insert("todos", { id: "a", title: "one", rank: 1 });
    await engine.update("todos", "a", { rank: undefined });
    expect(await engine.get("todos", "a")).toEqual({ id: "a", title: "one" });
  });

  it("folds unsent updates into one event with a new id", async () => {
    const { engine } = await openTodoEngine();
    await engine.insert("todos", { id: "a", title: "one" });
    const [first] = await engine.pendingEvents();
    await engine.update("todos", "a", { title: "two" });
    await engine.update("todos", "a", { title: "three" });
    const pending = await engine.pendingEvents();
    expect(pending).toMatchObject([
      { type: "insert", payload: { title: "three" }, localSeq: first!.localSeq, previous: null },
    ]);
    expect(pending[0]!.eventId).not.toBe(first!.eventId);
  });

  it("never reuses a local sequence number after pruning", async () => {
    const backend = createMockSyncBackend();
    const { engine } = await openTodoEngine({ sync: backend });
    await engine.insert("todos", { id: "a", title: "one" });
    const [first] = await engine.pendingEvents();
    await engine.sync();
    expect(await engine.prune()).toEqual({ events: 1, deletedRows: 0 });
    await engine.update("todos", "a", { title: "two" });
    const [second] = await engine.pendingEvents();
    expect(second!.localSeq).toBeGreaterThan(first!.localSeq);
  });
});

describe("opening", () => {
  it("writes nothing when the app has not changed", async () => {
    const { device } = await openTodoEngine();
    const reopened = createTestDevice(device.database);
    await openTodoEngine({}, reopened);
    expect(reopened.statements).toHaveLength(1);
  });

  it("adds new indexes and drops the ones no longer declared", async () => {
    const { device } = await openTodoEngine();
    await openTodoEngine(
      { collections: { todos: { key: "id", indexes: ["title", "rank"] } } },
      createTestDevice(device.database),
    );
    const indexes = device.database
      .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name LIKE 'es_rows_todos%'")
      .all();
    expect(indexes).toEqual([{ name: "es_rows_todos__rank" }, { name: "es_rows_todos__title" }]);
  });
});

describe("push", () => {
  it("never folds an event that is being sent", async () => {
    const backend = createMockSyncBackend();
    const sent: OutboundEvent[] = [];
    let editDuringPush: (() => Promise<void>) | null = null;
    const { engine, device } = await openTodoEngine({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          sent.push(...events);
          await editDuringPush?.();
          editDuringPush = null;
          return backend.push(events);
        },
      },
    });
    await engine.insert("todos", { id: "a", title: "one" });
    editDuringPush = () => engine.update("todos", "a", { title: "two" });
    await engine.sync();
    expect(sent.map((event) => event.payload.title)).toEqual(["one", "two"]);
    expect(readTodos(device).a!.title).toBe("two");
    expect(await engine.pendingEvents()).toEqual([]);
  });

  it("keeps a transaction in one request and one row out of the same request twice", async () => {
    const batches: OutboundEvent[][] = [];
    const backend = createMockSyncBackend();
    const { engine } = await openTodoEngine({
      pushBatchSize: 2,
      sync: {
        pull: backend.pull,
        push: (events) => {
          batches.push([...events]);
          return backend.push(events);
        },
      },
    });
    await engine.insert("todos", [
      { id: "a", title: "1" },
      { id: "b", title: "1" },
      { id: "c", title: "1" },
    ]);
    await engine.delete("todos", "a");
    await engine.insert("todos", { id: "a", title: "2" });
    await engine.sync();
    expect(batches.map((batch) => batch.map((event) => `${event.type}:${event.key}`))).toEqual([
      ["insert:a", "insert:b", "insert:c"],
      ["delete:a"],
      ["insert:a"],
    ]);
  });

  it("holds back later events of a row whose earlier event waits for a retry", async () => {
    let clock = 1_000;
    let isDown = true;
    const backend = createMockSyncBackend({
      rejectPush: (event) =>
        event.key === "a" && isDown ? { message: "busy", retryable: true } : undefined,
    });
    const { engine } = await openTodoEngine({ sync: backend, now: () => clock });
    await engine.insert("todos", { id: "a", title: "one" });
    await engine.sync();
    await engine.delete("todos", "a");
    await engine.insert("todos", { id: "b", title: "other" });
    await engine.sync();
    expect(backend.events.map((event) => event.key)).toEqual(["b"]);

    isDown = false;
    clock += 60_000;
    await engine.sync();
    expect(backend.events.map((event) => `${event.type}:${event.key}`)).toEqual([
      "insert:b",
      "insert:a",
      "delete:a",
    ]);
  });

  it("does not count an unreachable server as an attempt", async () => {
    const backend = createMockSyncBackend();
    const { engine } = await openTodoEngine({ sync: backend, retry: { maxAttempts: 1 } });
    await engine.insert("todos", { id: "a", title: "one" });
    backend.failNextPushes(3);
    for (let attempt = 0; attempt < 3; attempt++) {
      expect((await engine.sync()).pushError).toBeInstanceOf(Error);
    }
    expect(await engine.sync()).toMatchObject({ pushed: 1, deadLettered: 0 });
  });

  it("splits a request the server calls too large", async () => {
    const backend = createMockSyncBackend();
    const { engine } = await openTodoEngine({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          if (events.length > 1 || events[0]!.key === "huge") {
            throw Object.assign(new Error("too large"), { status: 413 });
          }
          return backend.push(events);
        },
      },
    });
    for (const id of ["a", "huge", "b"]) await engine.insert("todos", { id, title: id });
    expect(await engine.sync()).toMatchObject({ pushed: 2, deadLettered: 1 });
    expect(await engine.deadLetters()).toMatchObject([{ key: "huge", code: "PAYLOAD_TOO_LARGE" }]);
  });

  it("queues a dead letter again as the newest edit", async () => {
    let refuses = true;
    const backend = createMockSyncBackend({
      rejectPush: () => (refuses ? { message: "no" } : undefined),
    });
    const { engine, device } = await openTodoEngine({ sync: backend });
    await engine.insert("todos", { id: "a", title: "refused" });
    await engine.sync();
    refuses = false;
    backend.seed({ collectionId: "todos", key: "a", payload: { id: "a", title: "remote" } });
    await engine.sync();
    expect(readTodos(device).a!.title).toBe("remote");

    const [letter] = await engine.deadLetters();
    await engine.retryDeadLetter(letter!.eventId);
    expect(readTodos(device).a!.title).toBe("refused");
    await engine.sync();
    expect(backend.events.at(-1)!.payload).toEqual({ id: "a", title: "refused" });
    expect(await engine.deadLetters()).toEqual([]);
  });
});

describe("pull", () => {
  it("applies a page and moves the cursor in one transaction", async () => {
    const backend = createMockSyncBackend();
    const { engine, device } = await openTodoEngine({ sync: backend });
    backend.seed({ collectionId: "todos", key: "a", payload: { id: "a", title: "remote" } });
    device.failWhen((sql) => sql.includes("SET pull_cursor"));
    await expect(engine.sync()).rejects.toThrow("simulated crash");
    device.failWhen(null);
    expect(readTodos(device)).toEqual({});
    expect((await engine.state()).pullCursor).toBe(0);
    await engine.sync();
    expect(readTodos(device).a!.title).toBe("remote");
  });

  it("keeps an unsent edit visible, then shows the remote row if the edit is refused", async () => {
    let refuses = false;
    const backend = createMockSyncBackend({
      rejectPush: () => (refuses ? { message: "stale", code: "CONFLICT" } : undefined),
    });
    const { engine, device } = await openTodoEngine({ sync: backend });
    await engine.insert("todos", { id: "a", title: "mine" });
    await engine.sync();
    await engine.update("todos", "a", { title: "my edit" });
    backend.seed({ collectionId: "todos", key: "a", payload: { id: "a", title: "theirs" } });

    backend.failNextPushes(1);
    expect(await engine.sync()).toMatchObject({ parked: 1, applied: 0 });
    expect(readTodos(device).a!.title).toBe("my edit");

    refuses = true;
    expect(await engine.sync()).toMatchObject({ deadLettered: 1 });
    expect(readTodos(device).a!.title).toBe("theirs");
    expect(await engine.deadLetters()).toMatchObject([{ reason: "conflict" }]);
  });

  it("recognises its own event when the server's answer was lost", async () => {
    const backend = createMockSyncBackend();
    let losesAnswer = true;
    const { engine, device } = await openTodoEngine({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          const answer = await backend.push(events);
          if (losesAnswer) throw new Error("connection lost");
          return answer;
        },
      },
    });
    await engine.insert("todos", { id: "a", title: "one" });
    await engine.sync();
    expect(await engine.pendingEvents()).toEqual([]);
    losesAnswer = false;
    await engine.update("todos", "a", { title: "two" });
    await engine.sync();
    expect(backend.events).toHaveLength(2);
    expect(readTodos(device).a!.title).toBe("two");
  });

  it("stores events of unknown collections and newer schemas until it can use them", async () => {
    const backend = createMockSyncBackend();
    const { engine, device } = await openTodoEngine({ sync: backend });
    backend.seed({ collectionId: "notes", key: "n", payload: { id: "n", text: "hi" } });
    expect(await engine.sync()).toMatchObject({ parked: 1 });

    const upgraded = await openTodoEngine(
      { sync: backend, collections: { todos: { key: "id" }, notes: { key: "id" } } },
      createTestDevice(device.database),
    );
    expect(await upgraded.engine.get("notes" as "todos", "n")).toEqual({ id: "n", text: "hi" });
  });

  it("ignores an event the row already contains", async () => {
    const backend = createMockSyncBackend();
    const { engine, device } = await openTodoEngine({ sync: backend, pullOverlap: 100 });
    backend.seed({ collectionId: "todos", key: "a", payload: { id: "a", title: "old" } });
    await engine.sync();
    await engine.update("todos", "a", { title: "new" });
    await engine.sync();
    expect(await engine.sync()).toMatchObject({ applied: 0 });
    expect(readTodos(device).a!.title).toBe("new");
  });
});

/** Refuses an edit whose `baseVersion` is not the row's current version. */
function createConflictCheckingBackend() {
  const backend = createMockSyncBackend({
    rejectPush: (event) => {
      if (backend.events.some(({ eventId }) => eventId === event.eventId)) return undefined;
      const current = backend.events.filter(({ key }) => key === event.key).at(-1)?.eventId ?? null;
      return current === event.baseVersion ? undefined : { message: "stale", code: "CONFLICT" };
    },
  });
  return backend;
}

describe("a newer queued edit", () => {
  it("survives the echo of the older event it was made on top of", async () => {
    const backend = createMockSyncBackend();
    let duringPush: (() => Promise<void>) | null = null;
    let refusesPush = false;
    const { engine, device } = await openTodoEngine({
      sync: {
        pull: backend.pull,
        push: async (events) => {
          if (refusesPush) throw new Error("push is down, pull works");
          const answer = await backend.push(events);
          await duringPush?.();
          refusesPush = true;
          return answer;
        },
      },
    });
    await engine.insert("todos", { id: "a", title: "one", rank: 1 });
    duringPush = () => engine.update("todos", "a", { title: "two", rank: undefined });
    await engine.sync();
    const readRow = () =>
      device.database.prepare("SELECT data, global_seq FROM es_rows_todos").get() as {
        data: string;
        global_seq: number;
      };
    expect(readRow()).toEqual({ data: '{"id":"a","title":"two"}', global_seq: 1 });
    await engine.sync();
    expect(readRow()).toEqual({ data: '{"id":"a","title":"two"}', global_seq: 1 });
    // Another edit keeps what the row already contains.
    await engine.update("todos", "a", { title: "three" });
    expect(readRow().global_seq).toBe(1);
  });

  it("only learns the sequence when the older event comes back after a lost answer", async () => {
    const backend = createMockSyncBackend();
    let losesAnswer = true;
    let mustEdit = false;
    const { engine, device } = await openTodoEngine({
      sync: {
        pull: async (since) => {
          // The edit happens after the push, before its echo arrives.
          if (mustEdit) await engine.update("todos", "a", { title: "two" });
          mustEdit = false;
          return backend.pull(since);
        },
        push: async (events) => {
          const answer = await backend.push(events);
          if (!losesAnswer) return answer;
          losesAnswer = false;
          mustEdit = true;
          throw new Error("lost answer");
        },
      },
    });
    await engine.insert("todos", { id: "a", title: "one" });
    await engine.sync();
    expect(readTodos(device).a!.title).toBe("two");
    expect(await engine.pendingEvents()).toMatchObject([{ payload: { title: "two" } }]);
    await engine.sync();
    expect(backend.events.map((event) => event.payload.title)).toEqual(["one", "two"]);
    expect(readTodos(device).a!.title).toBe("two");
  });

  it("no longer builds on an event the server refused", async () => {
    let refuses = true;
    const checking = createConflictCheckingBackend();
    const { engine } = await openTodoEngine({
      conflictDetection: true,
      foldPendingUpdates: false,
      sync: {
        pull: checking.pull,
        push: async (events) => {
          if (!refuses) return checking.push(events);
          refuses = false;
          return { confirmed: [], failed: [{ eventId: events[0]!.eventId, message: "bad title" }] };
        },
      },
    });
    await engine.insert("todos", { id: "a", title: "bad" });
    await engine.update("todos", "a", { title: "good" });
    await engine.sync();
    expect(await engine.deadLetters()).toMatchObject([{ message: "bad title" }]);
    expect(checking.events.map((event) => event.payload.title)).toEqual(["good"]);
  });
});

describe("conflict detection", () => {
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
              const answer = await backend.push(events);
              if (current === "lost answer") throw new Error("lost answer");
              return answer;
            },
          },
        };
        let { engine, device } = await openTodoEngine(options);
        try {
          for (const action of steps) {
            if (action === "reopen") {
              ({ engine, device } = await openTodoEngine(
                options,
                createTestDevice(device.database),
              ));
            } else if (action === "prune") {
              await engine.prune();
            } else if (typeof action === "string") {
              failure = action;
              await engine.sync();
            } else if ("deleteKey" in action) {
              await engine.delete("todos", `k${action.deleteKey}`);
            } else {
              const id = `k${action.key}`;
              const isStored = (await engine.get("todos", id)) !== null;
              if (isStored) await engine.update("todos", id, { rank: action.value });
              else await engine.insert("todos", { id, title: id, rank: action.value });
            }
          }
          failure = null;
          await engine.sync();
          expect(await engine.deadLetters()).toEqual([]);
          expect(await engine.pendingEvents()).toEqual([]);
        } finally {
          device.database.close();
        }
      }),
      { numRuns: 300 },
    );
  }, 60_000);
});

describe("another server", () => {
  it("sends nothing to it under the default policy", async () => {
    const backend = createMockSyncBackend({ backendId: "home" });
    const { engine, device } = await openTodoEngine({ sync: backend });
    await engine.insert("todos", { id: "a", title: "one" });
    await engine.sync();
    await engine.update("todos", "a", { title: "two" });
    const pushCalls = backend.pushCalls;
    backend.setBackendId("elsewhere");
    await expect(engine.sync()).rejects.toThrow(BackendMismatchError);
    expect(backend.pushCalls).toBe(pushCalls);
    expect(await engine.pendingEvents()).toHaveLength(1);

    backend.setBackendId("home");
    await engine.sync();
    expect(await engine.pendingEvents()).toEqual([]);
    expect(readTodos(device).a!.title).toBe("two");
  });

  it("moves this device's rows to it with resetCursor", async () => {
    let backend = createMockSyncBackend({ backendId: "old" });
    const { engine, device } = await openTodoEngine({
      backendMismatch: "resetCursor",
      sync: { push: (events) => backend.push(events), pull: (since) => backend.pull(since) },
    });
    await engine.insert("todos", [
      { id: "a", title: "one" },
      { id: "b", title: "deleted" },
    ]);
    await engine.delete("todos", "b");
    await engine.sync();
    backend.seed({ collectionId: "todos", key: "r", payload: { id: "r", title: "remote" } });
    await engine.sync();

    backend = createMockSyncBackend({ backendId: "new" });
    backend.seed({ collectionId: "todos", key: "n", payload: { id: "n", title: "new server" } });
    await engine.update("todos", "a", { title: "two" });
    await engine.sync();
    expect(readTodos(device)).toEqual({
      a: { id: "a", title: "two" },
      n: { id: "n", title: "new server" },
    });
    expect(await engine.pendingEvents()).toEqual([]);
    const other = await openTodoEngine({ sync: backend });
    await other.engine.sync();
    expect(readTodos(other.device)).toEqual(readTodos(device));
  });
});

describe("convergence", () => {
  const step = fc.oneof(
    fc.record({
      kind: fc.constantFrom("write", "delete"),
      device: fc.nat(2),
      key: fc.nat(3),
      value: fc.nat(99),
    }),
    fc.record({
      kind: fc.constantFrom("sync", "lost answer", "offline", "reopen", "prune"),
      device: fc.nat(2),
    }),
  );

  it("three devices end with the server's rows, whatever fails on the way", async () => {
    await fc.assert(
      fc.asyncProperty(fc.array(step, { maxLength: 40 }), async (steps) => {
        const backend = createMockSyncBackend({ backendId: "one", pageSize: 3 });
        const failures: Array<"lost answer" | "offline" | null> = [null, null, null];
        const open = (index: number, device = createTestDevice()) =>
          openTodoEngine(
            {
              pushBatchSize: 2,
              pullOverlap: index,
              sync: {
                pull: backend.pull,
                push: async (events) => {
                  const failure = failures[index];
                  failures[index] = null;
                  if (failure === "offline") throw new Error("offline");
                  const answer = await backend.push(events);
                  if (failure === "lost answer") throw new Error("lost answer");
                  return answer;
                },
              },
            },
            device,
          );
        const devices = [await open(0), await open(1), await open(2)];
        try {
          for (const action of steps) {
            const { engine, device } = devices[action.device]!;
            if ("key" in action) {
              const id = `k${action.key}`;
              const exists = (await engine.get("todos", id)) !== null;
              if (action.kind === "delete") await engine.delete("todos", id);
              else if (exists) await engine.update("todos", id, { rank: action.value });
              else await engine.insert("todos", { id, title: id, rank: action.value });
              continue;
            }
            if (action.kind === "reopen") {
              devices[action.device] = await open(action.device, createTestDevice(device.database));
            } else if (action.kind === "prune") {
              await engine.prune();
            } else {
              if (action.kind !== "sync") failures[action.device] = action.kind as "offline";
              await engine.sync();
            }
          }
          failures.fill(null);
          for (let round = 0; round < 2; round++) {
            for (const { engine } of devices) await engine.sync();
          }

          const expected: Record<string, unknown> = {};
          for (const event of backend.events) {
            if (event.type === "delete") delete expected[event.key];
            else expected[event.key] = event.payload;
          }
          for (const { engine, device } of devices) {
            expect(readTodos(device)).toEqual(expected);
            expect(await engine.pendingEvents()).toEqual([]);
            expect(device.database.prepare("SELECT * FROM es_inbox").all()).toEqual([]);
          }
        } finally {
          for (const { device } of devices) device.database.close();
        }
      }),
      { numRuns: 300 },
    );
  }, 60_000);
});

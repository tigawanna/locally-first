import {
  and,
  createCollection,
  createLiveQueryCollection,
  createTransaction,
  eq,
  gt,
  gte,
  ilike,
  inArray,
  isNull,
  isUndefined,
  like,
  lower,
  lt,
  lte,
  not,
  or,
} from "@tanstack/db";
import fc from "fast-check";
import { describe, expect, it, vi } from "vite-plus/test";

import { createEngineMutationFn, sqliteCollectionOptions } from "../collection";
import { watchQuery } from "../watch-query";
import { createMockSyncBackend, createTestDevice, openTodoEngine, type Todo } from "./helpers";

function makeTodos(count: number): Todo[] {
  return Array.from({ length: count }, (_, rank) => ({
    id: `t${String(rank).padStart(4, "0")}`,
    title: `todo ${rank}`,
    rank,
    done: rank % 2 === 0,
  }));
}

async function openCollection(rows: Todo[] = [], evictAfterMs?: number) {
  const backend = createMockSyncBackend();
  const { engine, device } = await openTodoEngine({ sync: backend });
  if (rows.length > 0) await engine.insert("todos", rows);
  const todos = createCollection(
    sqliteCollectionOptions<Todo>({ engine, collectionId: "todos", evictAfterMs }),
  );
  return { engine, device, backend, todos };
}

function newest(todos: Awaited<ReturnType<typeof openCollection>>["todos"], limit: number) {
  return createLiveQueryCollection((q) =>
    q
      .from({ todo: todos })
      .orderBy(({ todo }) => todo.rank, "desc")
      .limit(limit),
  );
}

const ranksOf = (rows: Iterable<{ rank?: number | null }>) => [...rows].map((row) => row.rank);

describe("loading", () => {
  it("reads only the rows of the window", async () => {
    const { todos } = await openCollection(makeTodos(1_000));
    const query = newest(todos, 5);
    await query.preload();
    expect(ranksOf(query.toArray)).toEqual([999, 998, 997, 996, 995]);
    expect(todos.size).toBeLessThan(20);
  });

  it("uses the declared index", async () => {
    const { device, todos } = await openCollection(makeTodos(100));
    device.statements.length = 0;
    await newest(todos, 5).preload();
    const read = device.statements.find((sql) => sql.includes("LIMIT"))!;
    const plan = device.database.prepare(`EXPLAIN QUERY PLAN ${read}`).all(5) as Array<{
      detail: string;
    }>;
    expect(plan.map((step) => step.detail).join()).toContain("es_rows_todos__rank");
  });

  it("moves the window when a row leaves it, enters it, or is deleted", async () => {
    const { engine, todos, backend } = await openCollection(makeTodos(100));
    const query = newest(todos, 3);
    await query.preload();
    await engine.delete("todos", "t0098");
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([99, 97, 96]));
    await engine.update("todos", "t0099", { rank: -1 });
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([97, 96, 95]));
    await engine.insert("todos", { id: "x", title: "top", rank: 500 });
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([500, 97, 96]));
    backend.seed({
      collectionId: "todos",
      key: "r",
      payload: { id: "r", title: "remote", rank: 600 },
    });
    await engine.sync();
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([600, 500, 97]));
    // The rest of the table stayed on disk.
    expect(todos.size).toBeLessThan(30);
  });

  it("keeps a big pull out of memory", async () => {
    const { engine, todos, backend } = await openCollection(makeTodos(10));
    const query = newest(todos, 3);
    await query.preload();
    for (const row of makeTodos(2_000)) {
      backend.seed({
        collectionId: "todos",
        key: `r-${row.id}`,
        payload: { ...row, id: `r-${row.id}` },
      });
    }
    await engine.sync();
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([1999, 1998, 1997]));
    expect(todos.size).toBeLessThan(30);
  });

  it("drops rows no query uses any more", async () => {
    const { todos } = await openCollection(makeTodos(50), 1);
    const all = createLiveQueryCollection({ query: (q) => q.from({ todo: todos }), gcTime: 1 });
    const kept = newest(todos, 3);
    await kept.preload();
    const subscription = all.subscribeChanges(() => {});
    await all.preload();
    expect(todos.size).toBe(50);
    subscription.unsubscribe();
    await vi.waitFor(() => expect(todos.size).toBeLessThan(10), { timeout: 5_000 });
    expect(ranksOf(kept.toArray)).toEqual([49, 48, 47]);
  });

  it("reloads everything after a reset", async () => {
    let backend = createMockSyncBackend({ backendId: "old" });
    const { engine } = await openTodoEngine({
      backendMismatch: "resetCursor",
      sync: { push: (events) => backend.push(events), pull: (since) => backend.pull(since) },
    });
    backend.seed({ collectionId: "todos", key: "r", payload: { id: "r", title: "old server" } });
    await engine.insert("todos", { id: "a", title: "mine" });
    await engine.sync();
    const todos = createCollection(
      sqliteCollectionOptions<Todo>({ engine, collectionId: "todos" }),
    );
    const query = createLiveQueryCollection((q) => q.from({ todo: todos }));
    await query.preload();
    expect(query.size).toBe(2);
    backend = createMockSyncBackend({ backendId: "new" });
    await engine.sync();
    await vi.waitFor(() => expect(query.toArray.map((row) => row.id)).toEqual(["a"]));
  });
});

describe("writes", () => {
  it("shows an edit at once and keeps it after the commit", async () => {
    const { engine, todos } = await openCollection(makeTodos(10));
    const query = newest(todos, 3);
    await query.preload();
    const seen: Array<Array<number | null | undefined>> = [];
    query.subscribeChanges(() => seen.push(ranksOf(query.toArray)));
    const edit = todos.insert({ id: "n", title: "new", rank: 77 });
    expect(ranksOf(query.toArray)).toEqual([77, 9, 8]);
    await edit.when("settled");
    expect(await engine.get("todos", "n")).toMatchObject({ rank: 77 });
    expect(ranksOf(query.toArray)).toEqual([77, 9, 8]);
    // It never flickered back to the old window.
    expect(seen.every((ranks) => ranks[0] === 77)).toBe(true);
  });

  it("rolls back an insert whose key is stored but not loaded", async () => {
    const { engine, todos } = await openCollection(makeTodos(10));
    const query = newest(todos, 3);
    await query.preload();
    const insert = todos.insert({ id: "t0001", title: "duplicate", rank: 50 });
    await expect(insert.when("settled")).rejects.toThrow("already exists");
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([9, 8, 7]));
    expect(await engine.get("todos", "t0001")).toMatchObject({ title: "todo 1" });
  });

  it("stores the removal of a field", async () => {
    const { engine, todos } = await openCollection(makeTodos(3));
    const query = newest(todos, 3);
    await query.preload();
    await todos
      .update("t0001", (draft) => {
        delete draft.done;
      })
      .when("settled");
    expect(await engine.get("todos", "t0001")).toEqual({ id: "t0001", title: "todo 1", rank: 1 });
    expect(todos.get("t0001")).not.toHaveProperty("done");
  });

  it("rolls back when the disk write fails", async () => {
    const { todos, device } = await openCollection(makeTodos(10));
    const query = newest(todos, 3);
    await query.preload();
    device.failWhen((sql) => sql === "COMMIT");
    const edit = todos.update("t0009", (draft) => {
      draft.title = "lost";
    });
    expect(query.get("t0009")!.title).toBe("lost");
    await expect(edit.when("settled")).rejects.toThrow("simulated crash");
    device.failWhen(null);
    expect(query.get("t0009")!.title).toBe("todo 9");
  });

  it("commits an edit of two collections as one", async () => {
    const { engine } = await openTodoEngine({
      collections: { todos: { key: "id" }, notes: { key: "id" } },
    });
    const todos = createCollection(
      sqliteCollectionOptions<Todo>({ engine, collectionId: "todos" }),
    );
    const notes = createCollection(
      sqliteCollectionOptions<Todo>({ engine, collectionId: "notes" }),
    );
    todos.startSyncImmediate();
    notes.startSyncImmediate();
    const transaction = createTransaction({ mutationFn: createEngineMutationFn(engine) });
    transaction.mutate(() => {
      todos.insert({ id: "a", title: "todo" });
      notes.insert({ id: "a", title: "note" });
    });
    await transaction.when("settled");
    const pending = await engine.pendingEvents();
    expect(pending.map((event) => event.collectionId)).toEqual(["todos", "notes"]);
    expect(new Set(pending.map((event) => event.txId)).size).toBe(1);
  });
});

describe("queries give the same answer as plain TanStack DB", () => {
  const rowArbitrary = fc.record(
    {
      title: fc.constantFrom("Ab", "ab", "a%b", "a*b", "[x]", "é", "É", "z", "", "aB?"),
      rank: fc.constantFrom(-1, 0, 1, 2, 2.5, 10, null),
      done: fc.boolean(),
      // Mixed on purpose: SQLite reads `true` as 1.
      flag: fc.constantFrom<unknown>(true, false, 0, 1, "1", "[1]", [1]),
      nested: fc.record({ tag: fc.constantFrom("x", "y", "X") }),
    },
    { requiredKeys: ["title"] },
  );

  type Conditions = Array<(todo: any) => any>;
  const conditions: Conditions = [
    (todo) => eq(todo.done, true),
    (todo) => not(eq(todo.done, false)),
    (todo) => eq(todo.rank, 1),
    (todo) => eq(todo.flag, true),
    (todo) => eq(todo.flag, 0),
    (todo) => not(eq(todo.flag, 1)),
    (todo) => eq(todo.flag, "[1]"),
    (todo) => inArray(todo.flag, [0, 1]),
    (todo) => not(eq(todo.rank, 0)),
    (todo) => gt(todo.rank, 0),
    (todo) => not(gte(todo.rank, 2)),
    (todo) => or(lt(todo.rank, 0), eq(todo.nested.tag, "x")),
    (todo) => and(lte(todo.rank, 10), not(eq(todo.title, "ab"))),
    (todo) => inArray(todo.rank, [0, 1, 10]),
    (todo) => not(inArray(todo.title, ["ab", "z"])),
    (todo) => inArray(todo.title, ["[x]", "ab"]),
    (todo) => like(todo.title, "a%"),
    (todo) => not(like(todo.title, "%b")),
    (todo) => like(todo.title, "a*%"),
    (todo) => like(todo.title, "[%"),
    (todo) => like(todo.title, "a_b"),
    (todo) => ilike(todo.title, "a%B%"),
    (todo) => ilike(todo.title, "é"),
    (todo) => isNull(todo.rank),
    (todo) => not(isUndefined(todo.rank)),
    (todo) => isUndefined(todo.nested.tag),
    (todo) => eq(lower(todo.title), "ab"),
    (todo) => and(eq(lower(todo.title), "ab"), gt(todo.rank, 0)),
    (todo) => gt(todo.title, "a"),
    (todo) => eq(todo.id, "k3"),
    (todo) => gt(todo.id, "k3"),
  ];

  it("for random rows, conditions, orders and limits", async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(rowArbitrary, { maxLength: 25 }),
        fc.nat(conditions.length - 1),
        fc.constantFrom("rank", "title", "nested.tag"),
        fc.constantFrom("asc", "desc"),
        fc.constantFrom("first", "last"),
        fc.boolean(),
        fc.integer({ min: 1, max: 6 }),
        async (rows, conditionIndex, field, direction, nulls, byLocale, limit) => {
          const device = createTestDevice();
          const { engine } = await openTodoEngine({}, device);
          const todosWithId = rows.map((row, index) => ({ ...row, id: `k${index}` })) as Todo[];
          if (rows.length > 0) await engine.insert("todos", todosWithId);
          const todos = createCollection(
            sqliteCollectionOptions<Todo>({ engine, collectionId: "todos" }),
          );
          const query = createLiveQueryCollection((q) =>
            q
              .from({ todo: todos })
              .where(({ todo }) => conditions[conditionIndex]!(todo))
              .orderBy(
                ({ todo }) => (field === "nested.tag" ? todo.nested!.tag : todo[field as "rank"]),
                {
                  direction: direction as "asc",
                  nulls: nulls as "first",
                  stringSort: byLocale ? "locale" : "lexical",
                },
              )
              .orderBy(({ todo }) => todo.id)
              .limit(limit),
          );
          await query.preload();

          // The same query over a collection that simply holds every row.
          const { localOnlyCollectionOptions } = await import("@tanstack/db");
          const reference = createCollection(
            localOnlyCollectionOptions<Todo, string>({
              id: "reference",
              getKey: (row) => row.id,
              initialData: todosWithId,
            }),
          );
          const expected = createLiveQueryCollection((q) =>
            q
              .from({ todo: reference })
              .where(({ todo }) => conditions[conditionIndex]!(todo))
              .orderBy(
                ({ todo }) => (field === "nested.tag" ? todo.nested!.tag : todo[field as "rank"]),
                {
                  direction: direction as "asc",
                  nulls: nulls as "first",
                  stringSort: byLocale ? "locale" : "lexical",
                },
              )
              .orderBy(({ todo }) => todo.id)
              .limit(limit),
          );
          await expected.preload();
          expect(query.toArray.map((row) => row.id)).toEqual(expected.toArray.map((row) => row.id));
          device.database.close();
        },
      ),
      { numRuns: 1_000 },
    );
  }, 60_000);
});

describe("watchQuery", () => {
  it("runs again for the collections it names", async () => {
    const { engine } = await openTodoEngine();
    const totals: number[] = [];
    const stop = watchQuery<{ total: number }>(
      engine,
      { sql: "SELECT COUNT(*) AS total FROM todos", collections: ["todos"] },
      ([row]) => totals.push(row!.total),
    );
    await vi.waitFor(() => expect(totals).toEqual([0]));
    await engine.insert("todos", { id: "a", title: "one" });
    await vi.waitFor(() => expect(totals).toEqual([0, 1]));
    stop();
    await engine.insert("todos", { id: "b", title: "two" });
    expect(totals).toEqual([0, 1]);
  });
});

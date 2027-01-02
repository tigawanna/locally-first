import {
  and,
  BTreeIndex,
  count,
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
  localOnlyCollectionOptions,
  lower,
  lt,
  lte,
  not,
  or,
} from "@tanstack/db";
import fc from "fast-check";
import { describe, expect, it, vi } from "vite-plus/test";

import {
  createSyncedMutationFn,
  syncedCollectionOptions,
  UnsupportedQueryError,
} from "../tanstack";
import {
  connect,
  createFile,
  createMockSyncBackend,
  openDevice,
  type OpenDeviceOptions,
} from "./helpers";

type Todo = {
  id: string;
  title: string;
  rank: number | null;
  done: boolean | null;
  flag?: unknown;
  extra?: { tag?: string | null } | null;
};

const schema = `
  CREATE TABLE todos (
    id TEXT PRIMARY KEY, title TEXT NOT NULL COLLATE NOCASE, rank_number REAL, done BOOLEAN DEFAULT 0,
    flag, extra JSON
  );
  CREATE INDEX todos_rank ON todos(rank_number);
  CREATE TABLE notes (id TEXT PRIMARY KEY, todo_id TEXT, title TEXT);`;
const tables = {
  todos: { columns: { rank_number: { field: "rank" } } },
  notes: { columns: { todo_id: { field: "todoId" } } },
} as const;

async function openCollection(
  rowCount = 0,
  options: OpenDeviceOptions & { evictAfterMs?: number; allowJavaScriptFilters?: boolean } = {},
) {
  const { evictAfterMs, allowJavaScriptFilters, ...deviceOptions } = options;
  const backend = createMockSyncBackend();
  const device = await openDevice({ schema, tables, sync: backend, ...deviceOptions });
  for (let rank = 0; rank < rowCount; rank++) {
    device.run(
      `INSERT INTO todos(id, title, rank_number, done) VALUES (?, ?, ?, ?)`,
      `t${String(rank).padStart(4, "0")}`,
      `todo ${rank}`,
      rank,
      rank % 2,
    );
  }
  const todos = createCollection(
    syncedCollectionOptions<Todo>({
      events: device.events,
      collectionId: "todos",
      evictAfterMs,
      allowJavaScriptFilters,
    }),
  );
  return { ...device, backend, todos };
}

function newest(todos: Awaited<ReturnType<typeof openCollection>>["todos"], limit: number) {
  return createLiveQueryCollection((q) =>
    q
      .from({ todo: todos })
      .orderBy(({ todo }) => todo.rank, "desc")
      .limit(limit),
  );
}

const ranksOf = (rows: Iterable<{ rank: number | null }>) => [...rows].map((row) => row.rank);

describe("loading", () => {
  it("reads only the rows of the window, with the app's index", async () => {
    const { todos, events } = await openCollection(1_000);
    const execute = vi.spyOn(events.db, "execute");
    const query = newest(todos, 5);
    await query.preload();
    expect(ranksOf(query.toArray)).toEqual([999, 998, 997, 996, 995]);
    expect(todos.size).toBeLessThan(20);
    const read = execute.mock.calls.find(([sql]) => sql.includes("LIMIT"))!;
    const plan = await events.db.execute(`EXPLAIN QUERY PLAN ${read[0]}`, read[1]);
    expect(JSON.stringify(plan)).toContain("todos_rank");
    // Only the tie-break is sorted, not the whole table.
    expect(JSON.stringify(plan)).not.toContain("USE TEMP B-TREE FOR ORDER BY");
  });

  it("follows writes of the app, of a sync and of a background task", async () => {
    const path = createFile();
    const { todos, backend, run, events } = await openCollection(100, {
      connection: connect(path),
    });
    const query = newest(todos, 3);
    await query.preload();
    run(`DELETE FROM todos WHERE id = 't0098'`);
    await events.announceWrites();
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([99, 97, 96]));
    run(`UPDATE todos SET rank_number = -1 WHERE id = 't0099'`);
    await events.announceWrites();
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([97, 96, 95]));

    const seed = (id: string, rank: number) =>
      backend.seed({ collectionId: "todos", key: id, payload: { id, title: id, rank } });
    seed("r", 600);
    await events.sync();
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([600, 97, 96]));

    const task = await openDevice({ schema, tables, sync: backend, connection: connect(path) });
    seed("s", 700);
    await task.events.sync();
    task.run(`UPDATE todos SET rank_number = 650 WHERE id = 'r'`);
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([600, 97, 96]));
    await events.announceWrites();
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([700, 650, 97]));
    // The rest of the table stayed on disk.
    expect(todos.size).toBeLessThan(30);
  });

  it("keeps a big pull out of memory", async () => {
    const { todos, backend, events } = await openCollection(10);
    const query = newest(todos, 3);
    await query.preload();
    for (let rank = 0; rank < 2_000; rank++) {
      const id = `r${rank}`;
      backend.seed({ collectionId: "todos", key: id, payload: { id, title: id, rank } });
    }
    await events.sync();
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([1999, 1998, 1997]));
    expect(todos.size).toBeLessThan(30);
  });

  it("drops rows no query uses any more", async () => {
    const { todos } = await openCollection(50, { evictAfterMs: 1 });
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

  it("joins and groups", async () => {
    const { todos, run, events } = await openCollection(20);
    run(
      `INSERT INTO notes VALUES ('n1', 't0003', 'x'), ('n2', 't0003', 'y'), ('n3', 't0005', 'z')`,
    );
    const notes = createCollection(
      syncedCollectionOptions<{ id: string; todoId: string; title: string }>({
        events,
        collectionId: "notes",
      }),
    );
    const query = createLiveQueryCollection((q) =>
      q
        .from({ note: notes })
        .innerJoin({ todo: todos }, ({ note, todo }) => eq(note.todoId, todo.id))
        .groupBy(({ todo }) => todo.title)
        .select(({ note, todo }) => ({ title: todo.title, total: count(note.id) })),
    );
    await query.preload();
    const totals = query.toArray.map(({ title, total }) => `${title}: ${total}`);
    expect(totals.sort()).toEqual(["todo 3: 2", "todo 5: 1"]);
  });

  it("refuses a query that SQLite cannot run, unless told otherwise", async () => {
    const failing = await openCollection(3);
    const caseless = (todos: typeof failing.todos) =>
      createLiveQueryCollection((q) =>
        q.from({ todo: todos }).where(({ todo }) => eq(lower(todo.title), "todo 1")),
      );
    const errors = vi.spyOn(console, "error").mockImplementation(() => {});
    await expect(caseless(failing.todos).preload()).rejects.toThrow(UnsupportedQueryError);
    errors.mockRestore();
    const allowed = await openCollection(3, { allowJavaScriptFilters: true });
    const query = caseless(allowed.todos);
    await query.preload();
    expect(ranksOf(query.toArray)).toEqual([1]);
  });
});

describe("writes", () => {
  it("shows an edit at once and keeps it after the commit", async () => {
    const { todos, rows, queue } = await openCollection(10);
    const query = newest(todos, 3);
    await query.preload();
    const seen: Array<number | null | undefined> = [];
    query.subscribeChanges(() => seen.push(ranksOf(query.toArray)[0]));
    const edit = todos.insert({ id: "n", title: "new", rank: 77, done: null, extra: { tag: "x" } });
    expect(ranksOf(query.toArray)).toEqual([77, 9, 8]);
    await edit.when("settled");
    expect(ranksOf(query.toArray)).toEqual([77, 9, 8]);
    expect(rows("todos")[0]).toMatchObject({ id: "n", rank_number: 77, extra: '{"tag":"x"}' });
    expect(await queue()).toHaveLength(11);
    // It never flickered back to the old window.
    expect(new Set(seen)).toEqual(new Set([77]));
  });

  it("rolls back an insert whose key is stored but not loaded", async () => {
    const { todos, rows } = await openCollection(10);
    const query = newest(todos, 3);
    await query.preload();
    const insert = todos.insert({ id: "t0001", title: "duplicate", rank: 50, done: true });
    await expect(insert.when("settled")).rejects.toThrow("UNIQUE");
    await vi.waitFor(() => expect(ranksOf(query.toArray)).toEqual([9, 8, 7]));
    expect(rows("todos")[1]).toMatchObject({ title: "todo 1" });
  });

  it("changes only the edited columns, and empties one whose field is removed", async () => {
    const { todos, run, rows, events } = await openCollection(3);
    const query = newest(todos, 3);
    await query.preload();
    run(`UPDATE todos SET title = 'changed elsewhere' WHERE id = 't0001'`);
    const edit = todos.update("t0001", (draft) => {
      delete (draft as Partial<Todo>).done;
      draft.rank = 9;
    });
    await edit.when("settled");
    expect(rows("todos")[1]).toMatchObject({
      title: "changed elsewhere",
      rank_number: 9,
      done: null,
    });
    await events.announceWrites();
    expect(todos.get("t0001")).toMatchObject({ title: "changed elsewhere", done: null });
    await todos.delete("t0001").when("settled");
    expect(rows("todos")).toHaveLength(2);
  });

  it("refuses values the table cannot hold", async () => {
    const { todos, rows } = await openCollection(1);
    todos.startSyncImmediate();
    const unknownField = todos.insert({ id: "a", title: "x", colour: "red" } as never);
    await expect(unknownField.when("settled")).rejects.toThrow(/colour/);
    const date = todos.insert({ id: "a", title: "x", rank: new Date() } as never);
    await expect(date.when("settled")).rejects.toThrow(/Date/);
    expect(rows("todos")).toHaveLength(1);
  });

  it("commits an edit of two collections as one", async () => {
    const { todos, events } = await openCollection();
    const notes = createCollection(
      syncedCollectionOptions<{ id: string; title: string }>({ events, collectionId: "notes" }),
    );
    todos.startSyncImmediate();
    notes.startSyncImmediate();
    const transaction = createTransaction({ mutationFn: createSyncedMutationFn(events) });
    transaction.mutate(() => {
      todos.insert({ id: "a", title: "todo", rank: 1, done: false });
      notes.insert({ id: "a", title: "note" });
    });
    await transaction.when("settled");
    const pending = await events.pendingEvents();
    expect(pending.map((event) => event.collectionId)).toEqual(["todos", "notes"]);
    expect(new Set(pending.map((event) => event.txId)).size).toBe(1);
  });
});

describe("queries give the same answer as plain TanStack DB", () => {
  const rowArbitrary = fc.record({
    title: fc.constantFrom("Ab", "ab", "a%b", "a*b", "[x]", "é", "É", "z", "", "aB?", "1"),
    rank: fc.constantFrom(-1, 0, 1, 2, 2.5, 10, null),
    done: fc.constantFrom(true, false, null),
    // A column without a type keeps whatever it is given.
    flag: fc.constantFrom<unknown>(0, 1, 2.5, "1", "a", "", null),
    extra: fc.constantFrom<Todo["extra"]>(
      { tag: "x" },
      { tag: "y" },
      { tag: "X" },
      { tag: null },
      {},
      null,
    ),
  });

  const conditions: Array<(todo: any) => any> = [
    (todo) => eq(todo.done, true),
    (todo) => not(eq(todo.done, false)),
    (todo) => eq(todo.done, 1),
    (todo) => inArray(todo.done, [true]),
    (todo) => not(inArray(todo.done, [false, 1, "x"])),
    (todo) => eq(todo.rank, 1),
    (todo) => eq(todo.rank, "1"),
    (todo) => not(eq(todo.rank, true)),
    (todo) => eq(todo.title, 1),
    (todo) => not(eq(todo.title, 1)),
    (todo) => eq(todo.flag, 1),
    (todo) => not(eq(todo.flag, "1")),
    (todo) => inArray(todo.flag, [0, "1"]),
    (todo) => not(inArray(todo.flag, ["a", 1])),
    (todo) => not(eq(todo.rank, 0)),
    (todo) => gt(todo.rank, 0),
    (todo) => not(gte(todo.rank, 2)),
    (todo) => or(lt(todo.rank, 0), eq(todo.extra.tag, "x")),
    (todo) => and(lte(todo.rank, 10), not(eq(todo.title, "ab"))),
    (todo) => inArray(todo.rank, [0, 1, 10]),
    (todo) => not(inArray(todo.title, ["ab", "z"])),
    (todo) => inArray(todo.title, ["[x]", "ab"]),
    (todo) => inArray(todo.title, []),
    (todo) => like(todo.title, "a%"),
    (todo) => not(like(todo.title, "%b")),
    (todo) => like(todo.title, "a*%"),
    (todo) => like(todo.title, "[%"),
    (todo) => ilike(todo.title, "a%B%"),
    (todo) => isNull(todo.rank),
    (todo) => not(isUndefined(todo.rank)),
    (todo) => isNull(todo.extra),
    (todo) => isNull(todo.extra.tag),
    (todo) => isUndefined(todo.extra.tag),
    (todo) => not(eq(todo.extra.tag, "x")),
    (todo) => gt(todo.title, "a"),
    (todo) => eq(todo.id, "k3"),
    (todo) => gt(todo.id, "k3"),
  ];
  const javaScriptConditions: typeof conditions = [
    (todo) => like(todo.title, "a_b"),
    (todo) => ilike(todo.title, "é"),
    (todo) => eq(lower(todo.title), "ab"),
    (todo) => and(eq(lower(todo.title), "ab"), gt(todo.rank, 0)),
  ];

  async function compare(
    request: {
      rows: Array<Omit<Todo, "id">>;
      condition: (todo: any) => any;
      field: string;
      direction: "asc" | "desc";
      nulls: "first" | "last";
      limit: number | null;
    },
    stringSort: "lexical" | "locale",
    allowJavaScriptFilters: boolean,
  ): Promise<void> {
    const { condition, field, direction, nulls, limit } = request;
    const { connection, todos, run } = await openCollection(0, { allowJavaScriptFilters });
    const rows = request.rows.map((row, index) => ({ ...row, id: `k${index}` }));
    for (const { id, title, rank, done, flag, extra } of rows) {
      run(
        `INSERT INTO todos VALUES (?, ?, ?, ?, ?, ?)`,
        id,
        title,
        rank,
        done === null ? null : Number(done),
        flag as string,
        extra === null ? null : JSON.stringify(extra),
      );
    }
    const reference = createCollection(
      Object.assign(
        localOnlyCollectionOptions<Todo>({
          id: "reference",
          getKey: (row) => row.id,
          initialData: rows,
        }),
        { autoIndex: "eager", defaultIndexType: BTreeIndex },
      ),
    );
    const [found, expected] = [todos, reference].map((source) =>
      createLiveQueryCollection((q) => {
        const query = q
          .from({ todo: source as typeof todos })
          .where(({ todo }) => condition(todo))
          .orderBy(({ todo }: any) => (field === "extra.tag" ? todo.extra.tag : todo[field]), {
            direction,
            nulls,
            stringSort,
          })
          .orderBy(({ todo }) => todo.id);
        return limit === null ? query : query.limit(limit);
      }),
    );
    await Promise.all([found!.preload(), expected!.preload()]);
    const idsOf = (query: typeof found) => query!.toArray.map((row) => row.id);
    expect(idsOf(found)).toEqual(idsOf(expected));
    connection.close();
  }

  const requestOf = (possible: typeof conditions) =>
    fc.record({
      rows: fc.array(rowArbitrary, { maxLength: 25 }),
      condition: fc.constantFrom(...possible),
      field: fc.constantFrom("rank", "title", "done", "extra.tag"),
      direction: fc.constantFrom("asc" as const, "desc" as const),
      nulls: fc.constantFrom("first" as const, "last" as const),
      limit: fc.option(fc.integer({ min: 1, max: 6 }), { freq: 5 }),
    });

  it("in SQL, for random rows, conditions, orders and limits", async () => {
    await fc.assert(
      fc.asyncProperty(requestOf(conditions), (request) => compare(request, "lexical", false)),
      { numRuns: 1_000 },
    );
  }, 60_000);

  it("with JavaScript filters, when they are allowed", async () => {
    await fc.assert(
      fc.asyncProperty(
        requestOf([...conditions.slice(0, 8), ...javaScriptConditions]),
        fc.constantFrom("lexical" as const, "locale" as const),
        (request, stringSort) => compare(request, stringSort, true),
      ),
      { numRuns: 300 },
    );
  }, 60_000);
});

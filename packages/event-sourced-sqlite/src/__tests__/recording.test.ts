import { expect, it, describe } from "vite-plus/test";

import { OldDatabaseError, TableSetupError } from "../errors";
import { betterSqlite3 } from "../adapters";
import { openEventLog } from "../event-log";
import {
  appTables,
  type ConnectionKind,
  connect,
  createFile,
  createMockSyncBackend,
  openDevice,
} from "./helpers";

describe.each<ConnectionKind>(["shared", "expo", "op", "queued"])(
  "with a %s connection",
  (kind) => {
    it("records what the app writes and nothing that it writes itself", async () => {
      const backend = createMockSyncBackend();
      const phone = await openDevice({ kind, sync: backend });
      const laptop = await openDevice({ kind, sync: backend });
      phone.run(`INSERT INTO lists VALUES ('l1', 'Trip')`);
      phone.run(
        `INSERT INTO todos(id, list_id, title, tags) VALUES ('t1', 'l1', 'Pack', '["a",1]')`,
      );
      expect((await phone.events.pendingEvents()).map((event) => event.payload)).toEqual([
        { id: "l1", name: "Trip" },
        { id: "t1", listId: "l1", title: "Pack", done: false, rank: null, tags: ["a", 1] },
      ]);
      await phone.events.sync();
      await laptop.events.sync();
      expect(laptop.rows("todos")).toEqual(phone.rows("todos"));
      expect(await laptop.queue()).toEqual([]);

      laptop.run(`UPDATE todos SET done = 1, rank = 3 WHERE title LIKE 'P%'`);
      await laptop.events.sync();
      await phone.events.sync();
      expect(phone.rows("todos")).toEqual([
        { id: "t1", list_id: "l1", title: "Pack", done: 1, rank: 3, tags: '["a",1]' },
      ]);
    });
  },
);

describe("writes of the app", () => {
  it("records every kind of write", async () => {
    const { run, queue } = await openDevice();
    run(`INSERT INTO todos(id, title) VALUES ('a', 'one'), ('b', 'one'), ('c', 'one')`);
    run(`UPDATE todos SET title = 'two' WHERE id IN ('a', 'b')`);
    run(`UPDATE todos SET title = 'two' WHERE id = 'a'`); // Changes nothing.
    run(
      `INSERT INTO todos(id, title) VALUES ('a', 'three')
       ON CONFLICT(id) DO UPDATE SET title = excluded.title`,
    );
    run(`UPDATE todos SET id = 'd' WHERE id = 'c'`);
    run(`DELETE FROM todos WHERE id = 'b'`);
    expect(await queue()).toEqual([
      "insert:a",
      "insert:b",
      "insert:c",
      "update:a",
      "update:b",
      "update:a",
      "delete:c",
      "insert:d",
      "delete:b",
    ]);
  });

  it("forgets the events of a transaction that is rolled back", async () => {
    const { connection, run, queue } = await openDevice();
    run("BEGIN");
    run(`INSERT INTO todos(id, title) VALUES ('a', 'one')`);
    run("ROLLBACK");
    expect(await queue()).toEqual([]);
    expect(connection.inTransaction).toBe(false);
  });

  it("records rows that SQLite deletes together with their parent", async () => {
    const { run, queue, events } = await openDevice({ sync: createMockSyncBackend() });
    run(`INSERT INTO lists VALUES ('l1', 'Trip')`);
    run(`INSERT INTO todos(id, list_id, title) VALUES ('t1', 'l1', 'Pack')`);
    await events.sync();
    run(`DELETE FROM lists`);
    expect((await queue()).sort()).toEqual(["delete:l1", "delete:t1"]);
  });

  it("records writes of any other connection to the file", async () => {
    const path = createFile();
    const { queue } = await openDevice({ connection: connect(path) });
    connect(path).exec(`INSERT INTO todos(id, title) VALUES ('a', 'from elsewhere')`);
    expect(await queue()).toEqual(["insert:a"]);
  });

  it("gives the writes of one transaction() a shared id, and undoes them together", async () => {
    const batches: string[][] = [];
    const backend = createMockSyncBackend();
    const { run, events, queue } = await openDevice({
      pushBatchSize: 1,
      sync: {
        pull: backend.pull,
        push: (sent) => {
          batches.push(sent.map((event) => `${event.key}`));
          return backend.push([...sent]);
        },
      },
    });
    await events.transaction(() => {
      run(`INSERT INTO todos(id, title) VALUES ('a', 'one')`);
      run(`INSERT INTO todos(id, title) VALUES ('b', 'one')`);
    });
    run(`INSERT INTO todos(id, title) VALUES ('c', 'alone')`);
    const failed = events.transaction(async (app) => {
      await app.execute(`INSERT INTO todos(id, title) VALUES ('d', 'one')`);
      throw new Error("changed my mind");
    });
    await expect(failed).rejects.toThrow("changed my mind");
    expect(await queue()).toEqual(["insert:a", "insert:b", "insert:c"]);
    await events.sync();
    expect(batches).toEqual([["a", "b"], ["c"]]);
  });
});

describe("values", () => {
  const schema = `CREATE TABLE things (
    id INTEGER PRIMARY KEY, flag BOOLEAN, data JSON, photo BLOB, price REAL, note TEXT,
    secret TEXT, "odd ""name" TEXT, shout TEXT GENERATED ALWAYS AS (upper(note)) VIRTUAL
  )`;
  const tables = { things: { columns: { secret: false, note: { field: "remark" } } } } as const;

  it("arrive as they were stored", async () => {
    const backend = createMockSyncBackend();
    const phone = await openDevice({ schema, tables, sync: backend });
    const laptop = await openDevice({ schema, tables, sync: backend });
    phone.run(
      `INSERT INTO things(id, flag, data, photo, price, note, secret, "odd ""name") VALUES
        (1, 1, '{"a":[1,null,"x"]}', x'00FF10', 1.5, 'it''s "quoted" ü 🎬', 'mine', 'z'),
        (2, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
        (3, 0, 'null', x'', -0.25, '', NULL, '{"not":"json"}')`,
    );
    await phone.events.sync();
    expect(backend.events[0]!.payload).toEqual({
      id: 1,
      flag: true,
      data: { a: [1, null, "x"] },
      photo: "00FF10",
      price: 1.5,
      remark: 'it\'s "quoted" ü 🎬',
      'odd "name': "z",
    });
    await laptop.events.sync();
    // A JSON column that says `null` arrives without a value. Both mean the same.
    phone.run(`UPDATE things SET data = NULL WHERE id = 3`);
    phone.run(`UPDATE things SET secret = NULL`);
    expect(laptop.rows("things")).toEqual(phone.rows("things"));
  });

  it("does not refuse a write because text in a JSON column is not JSON", async () => {
    const { run, events } = await openDevice({ schema, tables });
    run(`INSERT INTO things(id, data) VALUES (1, 'oops')`);
    expect((await events.pendingEvents())[0]!.payload.data).toBe("oops");
  });

  it("does not record a change of a column that stays on the device", async () => {
    const { run, queue } = await openDevice({ schema, tables });
    run(`INSERT INTO things(id) VALUES (1)`);
    run(`UPDATE things SET secret = 'x'`);
    expect(await queue()).toEqual(["insert:1"]);
  });

  it("handles a table with very many columns", async () => {
    const names = Array.from({ length: 130 }, (_, index) => `c${index}`);
    const wide = {
      schema: `CREATE TABLE wide (id TEXT PRIMARY KEY, ${names.join(", ")})`,
      tables: { wide: {} },
      sync: createMockSyncBackend(),
    };
    const phone = await openDevice(wide);
    const laptop = await openDevice(wide);
    phone.run(`INSERT INTO wide(id, c0, c77, c129) VALUES ('a', 'x', 7, 'z')`);
    await phone.events.sync();
    await laptop.events.sync();
    expect(laptop.rows("wide")).toEqual(phone.rows("wide"));
  });

  it("sends the row as it was, when asked to, also after edits were combined", async () => {
    const backend = createMockSyncBackend();
    const titles: unknown[] = [];
    const { run, events } = await openDevice({
      sendPrevious: true,
      sync: {
        pull: backend.pull,
        push: (sent) => {
          for (const { previous, payload } of sent) titles.push([previous?.title, payload.title]);
          return backend.push([...sent]);
        },
      },
    });
    run(`INSERT INTO todos(id, title) VALUES ('a', 'one')`);
    await events.sync();
    for (const title of ["two", "three", "four"]) run(`UPDATE todos SET title = ?`, title);
    await events.sync();
    expect(titles).toEqual([
      [undefined, "one"],
      ["one", "four"],
    ]);
  });
});

describe("opening", () => {
  it("writes nothing when neither the app nor its migrations changed", async () => {
    const connection = connect();
    await openDevice({ connection });
    const changes = () => connection.prepare(`SELECT total_changes() AS total`).get();
    const version = () => connection.pragma("schema_version");
    const before = [changes(), version()];
    let runs = 0;
    await openDevice({ connection, migrate: { version: "1", run: () => runs++ } });
    expect([changes(), version()]).toEqual(before);
    expect(runs).toBe(0);
  });

  it("keeps recording after migrations that rebuild a table or drop a column", async () => {
    const connection = connect();
    const first = await openDevice({ connection });
    first.run(`INSERT INTO todos(id, title, rank) VALUES ('a', 'one', 1)`);
    const { queue, run, events } = await openDevice({
      connection,
      migrate: {
        version: "2",
        run: () =>
          connection.exec(
            `ALTER TABLE todos DROP COLUMN rank;
             UPDATE todos SET title = upper(title);
             CREATE TABLE new_lists (id TEXT PRIMARY KEY, name TEXT NOT NULL, color TEXT);
             INSERT INTO new_lists(id, name) SELECT * FROM lists;
             DROP TABLE lists;
             ALTER TABLE new_lists RENAME TO lists;`,
          ),
      },
    });
    // The migration itself is not an edit.
    expect(await queue()).toEqual(["insert:a"]);
    run(`INSERT INTO lists VALUES ('l1', 'Trip', 'red')`);
    run(`UPDATE todos SET title = 'two'`);
    expect((await events.pendingEvents()).slice(1).map((event) => event.payload)).toEqual([
      { id: "l1", name: "Trip", color: "red" },
      { id: "a", listId: null, title: "two", done: false, tags: null },
    ]);
  });

  it("notices triggers that a migration outside of it removed", async () => {
    const connection = connect();
    await openDevice({ connection });
    connection.exec(`DROP TABLE todos; ${appTables}`);
    const { run, queue } = await openDevice({ connection });
    run(`INSERT INTO todos(id, title) VALUES ('a', 'one')`);
    expect(await queue()).toEqual(["insert:a"]);
  });

  it("migrates once when the app and a background task start together", async () => {
    const path = createFile();
    await openDevice({ connection: connect(path), kind: "expo" });
    let runs = 0;
    const openUpdated = () => {
      const connection = connect(path);
      const run = async () => {
        runs += 1;
        await new Promise((resolve) => setTimeout(resolve, 20));
        connection.exec(`ALTER TABLE todos DROP COLUMN rank`);
      };
      return openDevice({ connection, kind: "expo", migrate: { version: "2", run } });
    };
    const [app, task] = await Promise.all([openUpdated(), openUpdated()]);
    app.run(`INSERT INTO todos(id, title) VALUES ('a', 'one')`);
    task.run(`INSERT INTO todos(id, title) VALUES ('b', 'one')`);
    expect(runs).toBe(1);
    expect(await app.queue()).toEqual(["insert:a", "insert:b"]);
  });

  it("goes on recording when a migration fails", async () => {
    const connection = connect();
    const { run, queue } = await openDevice({ connection });
    const failing = openDevice({
      connection,
      migrate: {
        version: "2",
        run: () => {
          throw new Error("bad migration");
        },
      },
    });
    await expect(failing).rejects.toThrow("bad migration");
    run(`INSERT INTO todos(id, title) VALUES ('a', 'one')`);
    expect(await queue()).toEqual(["insert:a"]);
  });

  it("stops recording a table that is no longer declared", async () => {
    const connection = connect();
    await openDevice({ connection });
    const { run, queue } = await openDevice({ connection, tables: { lists: {} } });
    run(`INSERT INTO todos(id, title) VALUES ('a', 'one')`);
    expect(await queue()).toEqual([]);
  });

  it("explains what is wrong with a table", async () => {
    const schema = `
      CREATE TABLE pair (a TEXT, b TEXT, PRIMARY KEY (a, b));
      CREATE TABLE loose (code TEXT, name TEXT);
      CREATE TABLE coded (code TEXT UNIQUE, name TEXT);`;
    const open = (tables: Parameters<typeof openEventLog>[0]["tables"]) =>
      openDevice({ schema, tables });
    await expect(open({ missing: {} })).rejects.toThrow(/does not exist/);
    await expect(open({ pair: {} })).rejects.toThrow(TableSetupError);
    await expect(open({ loose: { key: "code" } })).rejects.toThrow(/unique index/);
    await expect(open({ coded: { key: "code", columns: { nope: {} } } })).rejects.toThrow(/nope/);
    await expect(open({ coded: { key: "code", columns: { code: false } } })).rejects.toThrow(/key/);
    const { run, queue } = await open({ coded: { key: "code" } });
    run(`INSERT INTO coded VALUES ('x', 'one')`);
    expect(await queue()).toEqual(["insert:x"]);
  });

  it("recognises a file of version 0.1 and leaves it alone", async () => {
    const connection = connect();
    connection.exec(
      `CREATE TABLE es_schema (id INTEGER PRIMARY KEY, fingerprint TEXT NOT NULL);
       INSERT INTO es_schema VALUES (1, '[1,1,[],[]]')`,
    );
    await expect(openEventLog({ db: betterSqlite3(connection), tables: {} })).rejects.toThrow(
      OldDatabaseError,
    );
  });

  it("queues rows from before the table was synced, once", async () => {
    const connection = connect();
    connection.exec(`${appTables} INSERT INTO lists VALUES ('l1', 'Old')`);
    const { events, queue } = await openDevice({ connection, sync: createMockSyncBackend() });
    expect(await queue()).toEqual([]);
    expect(await events.logExistingRows("lists")).toBe(1);
    expect(await events.logExistingRows("lists")).toBe(0);
    await events.sync();
    expect(await events.logExistingRows("lists")).toBe(0);
  });
});

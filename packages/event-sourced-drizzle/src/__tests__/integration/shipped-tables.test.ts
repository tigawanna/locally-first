import Database from "better-sqlite3";
import { drizzle } from "drizzle-orm/better-sqlite3";
import { getTableConfig } from "drizzle-orm/sqlite-core";
import { describe, expect, it } from "vite-plus/test";

import { createSQLiteAdapter } from "../../adapters/sqlite";
import { createEventSourcedDrizzle } from "../../core/create-event-sourced-drizzle";
import type { OutboundEvent } from "../../core/protocol";
import type { DeadLetterRow, InboxRow, OutboxRow } from "../../internal/types";
import * as pgSchema from "../../schema/pg";
import * as sqliteSchema from "../../schema/sqlite";
import { createPgliteTestContext, createSqliteTestContext } from "../helpers/db";
import {
  columnSql,
  SQLITE_DDL,
  sqliteDeadLetter,
  sqliteInbox,
  sqliteOutbox,
  sqliteSyncMeta,
  sqliteTodos,
} from "../helpers/test-schema";

/** Every field the engine writes, so a new one cannot be forgotten in a table. */
const outboxFields: Record<keyof OutboxRow, true> = {
  eventId: true,
  collectionId: true,
  type: true,
  key: true,
  payload: true,
  previous: true,
  txId: true,
  clientId: true,
  schemaVersion: true,
  baseVersion: true,
  timestamp: true,
  localSeq: true,
  globalSeq: true,
  sync: true,
  syncStatus: true,
  attemptCount: true,
  lastAttemptAt: true,
  nextAttemptAt: true,
  lastError: true,
  lastErrorCode: true,
  retryable: true,
};
const inboxFields: Record<keyof InboxRow, true> = {
  eventId: true,
  globalSeq: true,
  collectionId: true,
  type: true,
  key: true,
  payload: true,
  previous: true,
  clientId: true,
  schemaVersion: true,
  timestamp: true,
  sync: true,
  skipped: true,
  skipReason: true,
  attemptCount: true,
  lastError: true,
};
const deadLetterFields: Record<keyof DeadLetterRow, true> = {
  eventId: true,
  collectionId: true,
  type: true,
  key: true,
  payload: true,
  previous: true,
  txId: true,
  clientId: true,
  schemaVersion: true,
  timestamp: true,
  localSeq: true,
  globalSeq: true,
  direction: true,
  reason: true,
  message: true,
  code: true,
  attemptCount: true,
  failedAt: true,
};

describe.each([
  {
    dialect: "sqlite",
    outbox: sqliteSchema.sqliteOutboxRequiredColumns,
    inbox: sqliteSchema.sqliteInboxRequiredColumns,
    deadLetter: sqliteSchema.sqliteDeadLetterColumns,
  },
  {
    dialect: "pg",
    outbox: pgSchema.pgOutboxRequiredColumns,
    inbox: pgSchema.pgInboxRequiredColumns,
    deadLetter: pgSchema.pgDeadLetterColumns,
  },
])("shipped $dialect tables", ({ outbox, inbox, deadLetter }) => {
  it("have a column for every field the engine writes", () => {
    expect(Object.keys(outbox).sort()).toEqual(Object.keys(outboxFields).sort());
    expect(Object.keys(inbox).sort()).toEqual(Object.keys(inboxFields).sort());
    expect(Object.keys(deadLetter).sort()).toEqual(Object.keys(deadLetterFields).sort());
  });
});

describe.each([
  { database: "sqlite", createContext: createSqliteTestContext },
  { database: "pglite", createContext: createPgliteTestContext },
])("shipped tables on $database", ({ createContext }) => {
  it("send a local change and park a rejected one", async () => {
    const sent: OutboundEvent[] = [];
    const device = await createContext({
      conflictDetection: true,
      sync: {
        push: async (events) => {
          sent.push(...events);
          const failed = events.map(({ eventId }) => ({ eventId, message: "Invalid" }));
          return { confirmed: [], failed };
        },
        pull: async () => ({ events: [], cursor: "0", hasMore: false }),
      },
    });
    await device.engine.mutate.insert("todos", { id: "a", title: "x", done: false });
    const result = await device.engine.sync();

    expect(result.errors).toEqual([]);
    expect(result.deadLettered).toBe(1);
    expect(sent).toMatchObject([{ key: "a", type: "insert", schemaVersion: 1 }]);
    expect(sent[0]?.txId).toBeTruthy();
    expect(sent[0]?.clientId).toBeTruthy();
  });
});

/** Outbox columns that version 0.0.1 did not have. */
const newOutboxColumns = new Set([
  "previous",
  "tx_id",
  "client_id",
  "schema_version",
  "base_version",
  "next_attempt_at",
]);

describe("an app that upgrades from 0.0.1", () => {
  it("sends the events that were stuck in its outbox, one transaction each", async () => {
    const sqlite = new Database(":memory:");
    sqlite.exec(SQLITE_DDL);
    const { columns } = getTableConfig(sqliteOutbox);
    const oldColumns = columns.filter((column) => !newOutboxColumns.has(column.name));
    sqlite.exec(`DROP TABLE sync_outbox;
      CREATE TABLE sync_outbox (${oldColumns.map(columnSql).join(", ")});
      INSERT INTO sync_outbox (event_id, collection_id, type, key, payload, timestamp, local_seq)
      VALUES ('e1', 'todos', 'insert', 'a', '{"id":"a","title":"x"}', 1, 1),
             ('e2', 'todos', 'insert', 'b', '{"id":"b","title":"y"}', 2, 2);`);

    // What drizzle-kit generates for a new column.
    for (const column of columns) {
      if (!newOutboxColumns.has(column.name)) continue;
      sqlite.exec(`ALTER TABLE sync_outbox ADD COLUMN ${columnSql(column)}`);
    }

    const requests: OutboundEvent[][] = [];
    const engine = await createEventSourcedDrizzle({
      adapter: createSQLiteAdapter(drizzle(sqlite) as never, {
        outbox: sqliteOutbox,
        inbox: sqliteInbox,
        syncMeta: sqliteSyncMeta,
        deadLetter: sqliteDeadLetter,
        collections: { todos: { table: sqliteTodos, keyColumn: sqliteTodos.id } },
      }),
      collections: { todos: { table: sqliteTodos, getKey: (row: { id: string }) => row.id } },
      clientId: "this-device",
      pushBatchSize: 1,
      sync: {
        push: async (events) => {
          requests.push([...events]);
          return {
            confirmed: events.map(({ eventId }, index) => ({ eventId, globalSeq: index + 1 })),
          };
        },
        pull: async () => ({ events: [], cursor: "0", hasMore: false }),
      },
    });
    const result = await engine.sync();
    sqlite.close();

    expect(result.errors).toEqual([]);
    expect(requests).toMatchObject([
      [{ eventId: "e1", txId: "e1", clientId: "this-device" }],
      [{ eventId: "e2", txId: "e2", clientId: "this-device" }],
    ]);
  });
});

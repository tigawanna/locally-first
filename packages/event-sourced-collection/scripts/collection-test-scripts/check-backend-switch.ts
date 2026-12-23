/**
 * Where does a pending edit end up when a device that synced with server A is
 * pointed at server B, and then back at A? Run once per mismatch policy.
 */
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

import { createEventSourcedDB } from "../../src/core/create-event-sourced-db";
import type { BackendMismatchPolicy, SyncTransport } from "../../src/core/types";
import { createMockSyncBackend } from "../../src/testing/mock-sync-backend";

type Todo = { id: string; title: string };

function makeTodo(id: string): Todo {
  return { id, title: "Task" };
}

function openTodoDb(options: { sync: SyncTransport; backendMismatch?: BackendMismatchPolicy }) {
  return createEventSourcedDB<{ todos: { getKey: (todo: Todo) => string } }>({
    ...options,
    persistence: createNodeSQLitePersistence({ database: new Database(":memory:") }),
    createCollection,
    persistedCollectionOptions,
    collections: { todos: { getKey: (todo: Todo) => todo.id } },
  });
}

for (const backendMismatch of ["resetCursor", "fail", undefined] as const) {
  const serverA = createMockSyncBackend({ backendId: "A" });
  const serverB = createMockSyncBackend({ backendId: "B" });
  let current = serverA;
  const sync: SyncTransport = {
    push: (events, context) => current.push(events, context),
    pull: (since, context) => current.pull(since, context),
  };
  const db = await openTodoDb({ sync, backendMismatch });

  serverA.seed({ collectionId: "todos", key: "theirs", payload: makeTodo("theirs") });
  await db.collections.todos.insert(makeTodo("mine")).when("settled");
  await db.sync();

  current = serverB;
  await db.collections.todos.insert(makeTodo("pending")).when("settled");
  const onB = await db.sync();
  const rowsWhileOnB = [...db.collections.todos.keys()];
  const pendingWhileOnB = db.getSyncStatus().pendingCount;

  current = serverA;
  await db.sync();

  console.log(backendMismatch ?? "(default)", {
    errorOnB: onB.errors[0]?.name ?? null,
    keysOnB: serverB.events.map((event) => event.key),
    rowsWhileOnB,
    pendingWhileOnB,
    keysOnAAfterReturning: serverA.events.map((event) => event.key),
  });
  db.dispose();
}
process.exit(0);

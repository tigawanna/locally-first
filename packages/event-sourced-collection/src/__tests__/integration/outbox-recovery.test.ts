import type { Collection } from "@tanstack/db";
import { describe, expect, it, vi } from "vite-plus/test";

import type { OutboxEntry, RowVersionEntry } from "../../core/types";
import { recoverOutbox, type OutboxJournalEntry } from "../../internal/outbox-recovery";
import type { AcceptMutationsCollection } from "../../internal/types";
import { makeTodo, openTodoDb } from "../helpers/node-db";

const todos = Array.from({ length: 50 }, (_, index) => makeTodo(`t${index}`));
const emptyJournal = { state: new Map() } as unknown as Collection<OutboxJournalEntry, string>;

async function openWithPreparedRows() {
  const db = await openTodoDb();
  await db.collections.todos.insert(todos).when("settled");
  const outbox = db.collections.outbox as unknown as Collection<OutboxEntry, string>;
  expect([...outbox.state.values()].map((entry) => entry.syncStatus)).toEqual(
    todos.map(() => "prepared"),
  );
  return {
    db,
    outbox,
    rowversions: db.collections.rowversions as unknown as Collection<RowVersionEntry, string>,
  };
}

// Each update or delete call recomputes the whole transaction, so a call per
// row made the first open after a 10,000-row import take close to a minute.
describe("outbox recovery of many rows", () => {
  it("marks every prepared row pending with one update", async () => {
    const { db, outbox, rowversions } = await openWithPreparedRows();
    const update = vi.spyOn(outbox, "update");

    const result = await recoverOutbox({
      journal: emptyJournal,
      outbox,
      rowversions,
      targets: { todos: db.collections.todos as unknown as AcceptMutationsCollection },
    });

    expect(result).toEqual({ recovered: todos.length, discarded: 0, journalsCompleted: 0 });
    expect([...outbox.state.values()].map((entry) => entry.syncStatus)).toEqual(
      todos.map(() => "pending"),
    );
    expect(update).toHaveBeenCalledTimes(1);
  });

  it("discards every row whose write never landed with one delete", async () => {
    const { outbox, rowversions } = await openWithPreparedRows();
    const remove = vi.spyOn(outbox, "delete");

    const result = await recoverOutbox({
      journal: emptyJournal,
      outbox,
      rowversions,
      targets: { todos: { get: () => undefined } as unknown as AcceptMutationsCollection },
    });

    expect(result).toEqual({ recovered: 0, discarded: todos.length, journalsCompleted: 0 });
    expect(outbox.state.size).toBe(0);
    expect(remove).toHaveBeenCalledTimes(1);
  });
});

import { describe, expect, it } from "vite-plus/test";

import type { OutboxEntry } from "../../core/types";
import { generateEventId } from "../../utils/uuid";
import { createMockSyncBackend } from "../../testing/mock-sync-backend";
import { makeTodo, openTodoDb } from "../helpers/node-db";

const ROW_COUNT = 10;
const NOISE_UPDATES_PER_ROW = 999;
const EXPECTED_EVENT_COUNT = ROW_COUNT + ROW_COUNT * NOISE_UPDATES_PER_ROW;

function latestTitle(round: number): string {
  return `round-${round}`;
}

function noiseUpdate(input: {
  base: OutboxEntry;
  title: string;
  previousTitle: string;
  localSeq: number;
  timestamp: number;
}): OutboxEntry {
  return {
    eventId: generateEventId(),
    collectionId: "todos",
    type: "update",
    key: input.base.key,
    payload: { ...input.base.payload, title: input.title },
    previous: { ...input.base.payload, title: input.previousTitle },
    txId: generateEventId(),
    clientId: input.base.clientId,
    schemaVersion: 1,
    baseVersion: input.base.eventId,
    timestamp: input.timestamp,
    localSeq: input.localSeq,
    globalSeq: null,
    sync: false,
    syncStatus: "pending",
    attemptCount: 0,
    lastAttemptAt: null,
    nextAttemptAt: null,
    lastError: null,
    lastErrorCode: null,
    retryable: null,
  };
}

describe("compaction at scale", () => {
  it("reduces 10,000 events to two events per unique row", async () => {
    const backend = createMockSyncBackend();
    const db = await openTodoDb({ compactOnWrite: false, sync: backend });
    const ids = Array.from({ length: ROW_COUNT }, (_, index) => `t${index}`);

    await db.collections.todos.insert(ids.map((id) => makeTodo(id, "initial"))).isPersisted.promise;
    await db.sync();

    const inserts = [...db.collections.outbox.state.values()];
    expect(inserts).toHaveLength(ROW_COUNT);
    expect(inserts.every((event) => event.sync)).toBe(true);

    const insertByKey = new Map(inserts.map((event) => [event.key, event]));
    const noise: OutboxEntry[] = [];
    let localSeq = ROW_COUNT;
    let timestamp = Date.now();

    // Seed the noisy history in one durable outbox transaction. The events are
    // pending rather than prepared: this test exercises compaction, not the
    // earlier mutation-capture path.
    for (let round = 0; round < NOISE_UPDATES_PER_ROW; round++) {
      for (const id of ids) {
        const base = insertByKey.get(id)!;
        noise.push(
          noiseUpdate({
            base,
            title: latestTitle(round),
            previousTitle: round === 0 ? "initial" : latestTitle(round - 1),
            localSeq: localSeq++,
            timestamp: timestamp++,
          }),
        );
      }
    }
    await db.collections.outbox.insert(noise).isPersisted.promise;

    const before = [...db.collections.outbox.state.values()];
    expect(before).toHaveLength(EXPECTED_EVENT_COUNT);
    expect(before.filter((event) => event.sync)).toHaveLength(ROW_COUNT);
    expect(before.filter((event) => !event.sync)).toHaveLength(ROW_COUNT * NOISE_UPDATES_PER_ROW);

    const result = await db.compact();

    expect(result).toEqual({
      compacted: ROW_COUNT,
      removed: ROW_COUNT * (NOISE_UPDATES_PER_ROW - 1),
      deferred: false,
    });

    const after = [...db.collections.outbox.state.values()];
    expect(after).toHaveLength(ROW_COUNT * 2);
    expect(after.filter((event) => event.sync)).toHaveLength(ROW_COUNT);
    expect(after.filter((event) => !event.sync)).toHaveLength(ROW_COUNT);

    for (const id of ids) {
      const events = after.filter((event) => event.key === id);
      expect(events).toHaveLength(2);

      const insert = events.find((event) => event.type === "insert");
      const update = events.find((event) => event.type === "update");

      expect(insert).toMatchObject({ sync: true, payload: { title: "initial" } });
      expect(update).toMatchObject({
        sync: false,
        compaction: true,
        payload: { title: latestTitle(NOISE_UPDATES_PER_ROW - 1) },
      });
    }
  }, 120_000);
});

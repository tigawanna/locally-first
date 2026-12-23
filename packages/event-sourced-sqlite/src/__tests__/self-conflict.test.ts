import { expect, it } from "vite-plus/test";

import type { OutboundEvent, SyncTransport } from "../types";
import { createMockSyncBackend, openTodoEngine } from "./helpers";

/** Refuses a stale base, and rows that `isInvalid` names. */
function createStrictBackend(isInvalid: (event: OutboundEvent) => boolean = () => false) {
  const backend: ReturnType<typeof createMockSyncBackend> = createMockSyncBackend({
    rejectPush: (event) => {
      if (isInvalid(event)) return { message: "Invalid", retryable: false };
      const head = backend.events.filter((stored) => stored.key === event.key).at(-1);
      if (!event.baseVersion || head?.eventId === event.baseVersion) return undefined;
      if (backend.events.some((stored) => stored.eventId === event.eventId)) return undefined;
      return { message: "Row changed since this edit", code: "CONFLICT", retryable: false };
    },
  });
  return backend;
}

it("does not conflict with itself when a gateway timed out after the server stored an edit", async () => {
  const backend = createStrictBackend();
  let isTimingOut = false;
  const sync: SyncTransport = {
    push: async (events) => {
      const answer = await backend.push!([...events]);
      if (isTimingOut) throw Object.assign(new Error("gateway timeout"), { status: 504 });
      return answer;
    },
    pull: async (since) => {
      if (isTimingOut) throw new Error("gateway timeout");
      return backend.pull!(since);
    },
  };
  const { engine } = await openTodoEngine({
    sync,
    conflictDetection: true,
    retry: { baseDelayMs: 0, maxDelayMs: 0 },
  });
  await engine.insert("todos", { id: "a", title: "one" });
  await engine.sync();
  await engine.update("todos", "a", { title: "two" });
  isTimingOut = true;
  await engine.sync().catch(() => {});

  await engine.update("todos", "a", { title: "three" });
  isTimingOut = false;
  await engine.sync();

  expect(await engine.deadLetters()).toEqual([]);
  expect(backend.events.at(-1)?.payload.title).toBe("three");
});

it("accepts the next edit after the server found one invalid", async () => {
  const backend = createStrictBackend((event) => event.payload.title === "too long");
  const sync: SyncTransport = {
    push: (events) => backend.push!([...events]),
    pull: (since) => backend.pull!(since),
  };
  const { engine } = await openTodoEngine({ sync, conflictDetection: true });
  await engine.insert("todos", { id: "a", title: "first" });
  await engine.sync();
  await engine.update("todos", "a", { title: "too long" });
  await engine.sync();
  expect(await engine.deadLetters()).toHaveLength(1);

  await engine.update("todos", "a", { title: "short" });
  await engine.sync();

  expect(await engine.deadLetters()).toHaveLength(1);
  expect(backend.events.at(-1)?.payload.title).toBe("short");
});

it("sends rows edited together in one transaction, also when one had an older edit", async () => {
  const backend = createMockSyncBackend();
  const sync: SyncTransport = {
    push: (events) => backend.push!([...events]),
    pull: (since) => backend.pull!(since),
  };
  const { engine } = await openTodoEngine({ sync });
  await engine.insert("todos", { id: "a", title: "one" });
  await engine.insert("todos", { id: "b", title: "one" });
  await engine.sync();
  await engine.update("todos", "a", { title: "alone" });
  await engine.mutate([
    { type: "update", collectionId: "todos", key: "a", changes: { title: "both" } },
    { type: "update", collectionId: "todos", key: "b", changes: { title: "both" } },
  ]);
  await engine.sync();

  const [first, second] = backend.events.slice(-2);
  expect([first?.key, second?.key].sort()).toEqual(["a", "b"]);
  expect(first?.txId).toBe(second?.txId);
});

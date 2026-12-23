import { afterEach, describe, expect, it } from "vite-plus/test";

import type { OutboundEvent, PushResponse, SyncTransport } from "../../core/protocol";
import { createSqliteEventLogBackend } from "../../testing/sqlite-event-log-backend";
import { createSqliteTestContext, type TestContext } from "../helpers/db";

const backends: Array<{ close: () => void }> = [];

afterEach(() => {
  while (backends.length > 0) backends.pop()?.close();
});

/**
 * An event log that refuses an edit not based on the newest version of its row.
 * `duringPush` runs once, after the events are stored and before the device
 * sees the answer.
 */
function createServer() {
  const backend = createSqliteEventLogBackend();
  backends.push(backend);
  const server = {
    isInvalid: (_event: OutboundEvent): boolean => false,
    duringPush: async (): Promise<void> => {},
    loseAnswer: false,
    seed: backend.seed,
    payloads: () =>
      backend
        .rawQuery<{ payload: string }>("SELECT payload FROM sync_events ORDER BY global_seq")
        .map((event) => JSON.parse(event.payload) as Record<string, unknown>),
  };
  const transport: SyncTransport = {
    pull: backend.pull!,
    push: async (events) => {
      const valid = events.filter((event) => !server.isInvalid(event));
      const invalid = events.filter((event) => server.isInvalid(event));
      const answer = (await backend.push!(valid)) as PushResponse;
      const duringPush = server.duringPush;
      server.duringPush = async () => {};
      await duringPush();
      if (server.loseAnswer) throw new Error("connection reset");
      const rejected = invalid.map(({ eventId }) => ({
        eventId,
        message: "Invalid",
        retryable: false,
      }));
      return { confirmed: answer.confirmed, failed: [...(answer.failed ?? []), ...rejected] };
    },
  };
  return { server, transport };
}

function openDevice(transport: SyncTransport): Promise<TestContext> {
  return createSqliteTestContext({
    sync: transport,
    conflictDetection: true,
    retry: { baseDelayMs: 0 },
  });
}

/** A device whose row "a" is on the server with the title "start". */
async function openDeviceWithSyncedRow() {
  const { server, transport } = createServer();
  const device = await openDevice(transport);
  await device.engine.mutate.insert("todos", { id: "a", title: "start", done: false });
  await device.engine.sync();
  const setTitle = (title: string) => device.engine.mutate.update("todos", "a", { title });
  return { server, transport, device, setTitle };
}

function readRow(device: TestContext) {
  return device.rawQuery<{ title: string; done: number }>("SELECT title, done FROM todos")[0];
}

function deadLetterReasons(device: TestContext): string[] {
  return device
    .rawQuery<{ reason: string }>("SELECT reason FROM sync_dead_letter ORDER BY failed_at")
    .map((letter) => letter.reason);
}

function pendingCount(device: TestContext): number {
  return device.rawQuery("SELECT event_id FROM sync_outbox WHERE sync = 0").length;
}

describe("local edits survive a sync", () => {
  it("keeps an edit made while the row is being pushed", async () => {
    const { server, transport, device, setTitle } = await openDeviceWithSyncedRow();
    await setTitle("old");
    server.duringPush = () => setTitle("new");

    await device.engine.sync();
    expect(readRow(device)?.title).toBe("new");

    await device.engine.mutate.update("todos", "a", { done: true });
    await device.engine.sync();
    expect(server.payloads().slice(1)).toEqual([
      { title: "old" },
      { title: "new" },
      { done: true },
    ]);
    expect(deadLetterReasons(device)).toEqual([]);
    expect(pendingCount(device)).toBe(0);

    const reader = await openDevice(transport);
    await reader.engine.sync();
    expect(readRow(reader)).toEqual({ title: "new", done: 1 });
  });

  it("keeps a queued edit when the answer to an earlier push was lost", async () => {
    const { server, transport, device, setTitle } = await openDeviceWithSyncedRow();
    await setTitle("old");
    server.duringPush = () => setTitle("new");
    server.loseAnswer = true;

    // The same sync pulls the echo of the push it got no answer to.
    const result = await device.engine.sync();
    expect(result.errors).toHaveLength(1);
    expect(readRow(device)?.title).toBe("new");

    server.loseAnswer = false;
    await device.engine.mutate.update("todos", "a", { done: true });
    await device.engine.sync();
    expect(server.payloads().slice(1)).toEqual([
      { title: "old" },
      { title: "new" },
      { done: true },
    ]);
    expect(deadLetterReasons(device)).toEqual([]);
    expect(pendingCount(device)).toBe(0);

    const reader = await openDevice(transport);
    await reader.engine.sync();
    expect(readRow(reader)).toEqual({ title: "new", done: 1 });
  });
});

describe("an edit after a rejected edit is no conflict", () => {
  async function openWithValidation() {
    const opened = await openDeviceWithSyncedRow();
    opened.server.isInvalid = (event) => event.payload.title === "too long";
    return opened;
  }

  it("when it was made after the rejection", async () => {
    const { server, device, setTitle } = await openWithValidation();
    await setTitle("too long");
    await device.engine.sync();
    expect(deadLetterReasons(device)).toEqual(["rejected"]);

    await setTitle("short");
    await device.engine.sync();
    expect(deadLetterReasons(device)).toEqual(["rejected"]);
    expect(server.payloads().at(-1)).toEqual({ title: "short" });
  });

  it("when it was made while the rejected edit was being pushed", async () => {
    const { server, device, setTitle } = await openWithValidation();
    await setTitle("too long");
    server.duringPush = () => setTitle("short");
    await device.engine.sync();
    await device.engine.sync();
    expect(deadLetterReasons(device)).toEqual(["rejected"]);

    // The rejection must not move the row back below the queued edit.
    await setTitle("shorter");
    await device.engine.sync();
    expect(deadLetterReasons(device)).toEqual(["rejected"]);
    expect(server.payloads().at(-1)).toEqual({ title: "shorter" });
  });

  it("when both edits were queued before the push", async () => {
    const { server, device, setTitle } = await openWithValidation();
    await setTitle("too long");
    await setTitle("short");
    await device.engine.sync();
    expect(deadLetterReasons(device)).toEqual(["rejected"]);
    expect(server.payloads().at(-1)).toEqual({ title: "short" });
  });

  it("but an edit based on an old version is still refused", async () => {
    const { server, device, setTitle } = await openWithValidation();
    server.seed({ collectionId: "todos", type: "update", key: "a", payload: { title: "remote" } });
    await setTitle("stale");
    await device.engine.sync();
    expect(deadLetterReasons(device)).toEqual(["conflict"]);
    expect(server.payloads().at(-1)).toEqual({ title: "remote" });
  });
});

import { afterEach, describe, expect, it } from "vite-plus/test";

import type { SyncTransport } from "../../core/protocol";
import type { MutationType } from "../../internal/types";
import { createSqliteEventLogBackend } from "../../testing/sqlite-event-log-backend";
import { createPgliteTestContext, createSqliteTestContext } from "../helpers/db";

const backends: Array<{ close: () => void }> = [];

afterEach(() => {
  while (backends.length > 0) backends.pop()?.close();
});

function createBackend(backendId?: string) {
  const backend = createSqliteEventLogBackend({ backendId });
  backends.push(backend);
  return backend;
}

describe.each([
  { database: "sqlite", createContext: createSqliteTestContext },
  { database: "pglite", createContext: createPgliteTestContext },
])("a change of another device [$database]", ({ createContext }) => {
  /** A device whose row "a" is on the server with the title "start". */
  async function openDeviceWithSyncedRow(conflictDetection = false) {
    const options = { conflictDetection, retry: { baseDelayMs: 0 } };
    const network = { backend: createBackend(), isPushDown: false, duringPush: async () => {} };
    const transport: SyncTransport = {
      pull: (since) => network.backend.pull!(since),
      push: async (events) => {
        if (network.isPushDown) throw new Error("server unreachable");
        const answer = await network.backend.push!(events);
        const duringPush = network.duringPush;
        network.duringPush = async () => {};
        await duringPush();
        return answer;
      },
    };
    const device = await createContext({ sync: transport, ...options });
    const { mutate } = device.engine;
    await mutate.insert("todos", { id: "a", title: "start", done: false });
    await device.engine.sync();

    return {
      network,
      device,
      mutate,
      setTitle: (title: string) => mutate.update("todos", "a", { title }),
      changeElsewhere: (payload: Record<string, unknown>, type: MutationType = "update") =>
        network.backend.seed({ collectionId: "todos", type, key: "a", payload }),
      /** What a new device shows after it reads the whole history. */
      readOnNewDevice: async () => {
        const reader = await createContext({ sync: network.backend, ...options });
        await reader.engine.sync();
        return reader.readTodos();
      },
    };
  }

  it("does not undo a newer edit that was already pushed", async () => {
    const { device, setTitle, changeElsewhere, readOnNewDevice } = await openDeviceWithSyncedRow();
    changeElsewhere({ title: "theirs" });
    await setTitle("mine");
    await device.engine.sync();

    expect(await device.readTodos()).toEqual([{ id: "a", title: "mine", done: false }]);
    expect(await readOnNewDevice()).toEqual(await device.readTodos());
  });

  it("still changes the fields that the newer edit left alone", async () => {
    const { device, setTitle, changeElsewhere, readOnNewDevice } = await openDeviceWithSyncedRow();
    changeElsewhere({ title: "theirs", done: true });
    await setTitle("mine");
    await device.engine.sync();

    expect(await device.readTodos()).toEqual([{ id: "a", title: "mine", done: true }]);
    expect(await readOnNewDevice()).toEqual(await device.readTodos());
  });

  it("does not undo an edit that is still queued", async () => {
    const opened = await openDeviceWithSyncedRow();
    const { network, device, setTitle, changeElsewhere, readOnNewDevice } = opened;
    changeElsewhere({ title: "theirs" });
    await setTitle("mine");
    network.isPushDown = true;
    await device.engine.sync();
    expect((await device.readTodos())[0]?.title).toBe("mine");

    network.isPushDown = false;
    await device.engine.sync();
    expect((await device.readTodos())[0]?.title).toBe("mine");
    expect(await readOnNewDevice()).toEqual(await device.readTodos());
  });

  it("does not undo an edit made during the push", async () => {
    const opened = await openDeviceWithSyncedRow();
    const { network, device, setTitle, changeElsewhere, readOnNewDevice } = opened;
    changeElsewhere({ title: "theirs" });
    await setTitle("mine");
    network.duringPush = () => setTitle("mine, later");
    await device.engine.sync();
    expect((await device.readTodos())[0]?.title).toBe("mine, later");

    await device.engine.sync();
    expect(await readOnNewDevice()).toEqual(await device.readTodos());
  });

  it("removes the row when it is a delete, as on every other device", async () => {
    const { device, setTitle, changeElsewhere, readOnNewDevice } = await openDeviceWithSyncedRow();
    changeElsewhere({}, "delete");
    await setTitle("mine");
    await device.engine.sync();

    expect(await device.readTodos()).toEqual([]);
    expect(await readOnNewDevice()).toEqual([]);
  });

  it("does not touch a row that was deleted and added again since", async () => {
    const opened = await openDeviceWithSyncedRow();
    const { device, mutate, changeElsewhere, readOnNewDevice } = opened;
    changeElsewhere({ done: true });
    changeElsewhere({}, "delete");
    await mutate.delete("todos", "a");
    await mutate.insert("todos", { id: "a", title: "again", done: false });
    await device.engine.sync();

    expect(await device.readTodos()).toEqual([{ id: "a", title: "again", done: false }]);
    expect(await readOnNewDevice()).toEqual(await device.readTodos());
  });

  it("wins when it is the newer one", async () => {
    const { device, setTitle, changeElsewhere } = await openDeviceWithSyncedRow();
    await setTitle("mine");
    await device.engine.sync();
    changeElsewhere({ title: "theirs" });
    await device.engine.sync();

    expect((await device.readTodos())[0]?.title).toBe("theirs");
  });

  it("wins when the device moved to a new server that counts from 1 again", async () => {
    const { network, device, setTitle, changeElsewhere } = await openDeviceWithSyncedRow();
    await setTitle("mine");
    await device.engine.sync();
    network.backend = createBackend("new server");
    changeElsewhere({ title: "theirs" });
    await device.engine.sync();

    expect((await device.readTodos())[0]?.title).toBe("theirs");
  });

  it("wins over a queued edit that conflict detection is going to refuse", async () => {
    const { network, device, setTitle, changeElsewhere } = await openDeviceWithSyncedRow(true);
    changeElsewhere({ title: "theirs" });
    await setTitle("mine");
    network.isPushDown = true;
    await device.engine.sync();
    network.isPushDown = false;
    const result = await device.engine.sync();

    expect(result.deadLettered).toBe(1);
    expect((await device.readTodos())[0]?.title).toBe("theirs");
  });
});

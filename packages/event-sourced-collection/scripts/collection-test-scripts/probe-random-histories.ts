/**
 * Random histories on two devices and one server, compared with two promises:
 * - converge: after everything has synced, every device shows the fold of the server log.
 * - ownRow: a row that only one device edits always shows that device's own last edit.
 * Usage: probe-random-histories.ts [runs] [firstSeed]
 */
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";

import { createEventSourcedDB } from "../../src/core/create-event-sourced-db";
import type { SyncTransport } from "../../src/core/types";
import { createMockSyncBackend } from "../../src/testing/mock-sync-backend";

type Note = { id: string; title: string; color: string };
const runs = Number(process.argv[2] ?? 100);
const firstSeed = Number(process.argv[3] ?? 1);
const fields = ["title", "color"] as const;

function random(seed: number) {
  let state = seed * 2654435761;
  return (limit: number) => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) % limit;
  };
}

type Fault =
  | "none"
  | "pushLost"
  | "pushRefused"
  | "pullLost"
  | "editDuringPush"
  | "editDuringPull"
  | "remoteDuringPush";

async function run(seed: number) {
  const pick = random(seed);
  const shared = pick(2) === 1;
  const options = {
    compactOnWrite: pick(2) === 1,
    recordLocalEchoes: pick(2) === 1,
    pullOverlap: pick(3),
    pushBatchSize: 1 + pick(3),
    loading: pick(3) === 0,
    conflictDetection: process.argv[4] === "conflicts",
  };
  const server = createMockSyncBackend({
    pageSize: 1 + pick(4),
    // The check docs/usage.md shows for conflictDetection.
    rejectPush: (event) => {
      if (!options.conflictDetection || !event.baseVersion) return undefined;
      const head = server.events.findLast((stored) => stored.key === event.key)?.eventId;
      if (server.events.some((stored) => stored.eventId === event.eventId)) return undefined;
      if (event.baseVersion === head) return undefined;
      if (process.env.SHOW_LOG) {
        const known = server.events.findIndex((stored) => stored.eventId === event.baseVersion);
        console.log(
          `refused ${event.type} ${event.key}=${event.payload.title}/${event.payload.color}: based on log #${known + 1}, newest is #${server.events.findIndex((stored) => stored.eventId === head) + 1}`,
        );
      }
      return { message: "Row changed since this edit", code: "CONFLICT", retryable: false };
    },
  });
  const trace: string[] = [];
  const problems: string[] = [];

  class Device {
    sqlite = new Database(":memory:");
    fault: Fault = "none";
    db!: Awaited<ReturnType<typeof open>>;
    expected = new Map<string, Note>();
    constructor(readonly name: string) {}
    transport: SyncTransport = {
      push: async (events, context) => {
        const fault = this.fault;
        if (fault === "pushRefused") throw new Error("offline");
        const response = await server.push!(events, context);
        if (fault === "pushLost") throw new Error("response lost");
        if (fault === "editDuringPush") {
          this.fault = "none";
          await this.edit("during push");
        }
        return response;
      },
      pull: async (since, context) => {
        if (this.fault === "pullLost") throw new Error("pull lost");
        const response = await server.pull!(since, context);
        if (this.fault === "editDuringPull") {
          this.fault = "none";
          await this.edit("during pull");
        }
        return response;
      },
    };
    key() {
      return shared ? `k${pick(2)}` : `${this.name}${pick(2)}`;
    }
    async start() {
      this.db = await open(this);
    }
    async restart() {
      this.db.dispose();
      await this.start();
    }
    async edit(when: string) {
      const id = this.key();
      const { notes } = this.db.collections;
      const current = notes.get(id);
      const value = String(trace.length);
      if (current && pick(4) === 0) {
        trace.push(`${this.name} delete ${id} ${when}`);
        this.expected.delete(id);
        await notes.delete(id).when("settled");
      } else if (current) {
        const field = fields[pick(2)]!;
        trace.push(`${this.name} ${id}.${field}=${value} ${when}`);
        this.expected.set(id, {
          ...(this.expected.get(id) ?? { id, title: "?", color: "?" }),
          [field]: value,
        });
        await notes.update(id, (draft) => void (draft[field] = value)).when("settled");
      } else {
        trace.push(`${this.name} insert ${id}=${value} ${when}`);
        const row = { id, title: value, color: value };
        this.expected.set(id, row);
        await notes.insert(row).when("settled");
      }
    }
    rows() {
      return Object.fromEntries(
        [...this.db.collections.notes.values()]
          .sort((a, b) => a.id.localeCompare(b.id))
          .map((n) => [n.id, `${n.title}/${n.color}`]),
      );
    }
    ownRows() {
      return Object.fromEntries(
        Object.entries(this.rows()).filter(([id]) => id.startsWith(this.name)),
      );
    }
    expectedRows() {
      return Object.fromEntries(
        [...this.expected.values()]
          .sort((a, b) => a.id.localeCompare(b.id))
          .map((n) => [n.id, `${n.title}/${n.color}`]),
      );
    }
  }
  function open(device: Device) {
    return createEventSourcedDB<{ notes: { getKey: (note: Note) => string } }>({
      sync: device.transport,
      persistence: createNodeSQLitePersistence({ database: device.sqlite }),
      createCollection,
      persistedCollectionOptions,
      compactOnWrite: options.compactOnWrite,
      recordLocalEchoes: options.recordLocalEchoes,
      conflictDetection: options.conflictDetection,
      pullOverlap: options.pullOverlap,
      pushBatchSize: options.pushBatchSize,
      retry: { baseDelayMs: 0, maxDelayMs: 0, maxAttempts: 1000 },
      ...(options.loading ? { eventHistory: "onDemand" } : {}),
      collections: { notes: { getKey: (note: Note) => note.id } },
    } as Parameters<typeof createEventSourcedDB>[0]) as never as Promise<any>;
  }
  const devices = [new Device("a"), new Device("b")];
  for (const device of devices) await device.start();
  const checkOwn = (device: Device, at: string) => {
    if (shared || problems.length) return;
    const actual = JSON.stringify(device.ownRows());
    const expected = JSON.stringify(device.expectedRows());
    if (actual !== expected)
      problems.push(`ownRow ${at}: ${device.name} shows ${actual}, edited ${expected}`);
  };
  for (let step = 0; step < 14; step++) {
    const device = devices[pick(2)]!;
    const action = pick(10);
    if (action < 5) await device.edit("");
    else if (action < 9) {
      const faults: Fault[] = [
        "none",
        "none",
        "pushLost",
        "pushRefused",
        "pullLost",
        "editDuringPush",
        "editDuringPull",
      ];
      device.fault = faults[pick(faults.length)]!;
      trace.push(`${device.name} sync ${device.fault}`);
      const result = await device.db.sync();
      const wanted = ["pushLost", "pushRefused", "pullLost"].includes(device.fault);
      if (result.errors.length && !wanted) problems.push(`error: ${result.errors[0].message}`);
      device.fault = "none";
    } else {
      trace.push(`${device.name} restart`);
      await device.restart();
    }
    checkOwn(device, `after step ${step}`);
  }
  for (let round = 0; round < 3; round++) for (const device of devices) await device.db.sync();
  const folded = new Map<string, Note>();
  for (const event of server.events) {
    if (event.type === "delete") folded.delete(String(event.key));
    else folded.set(String(event.key), event.payload as Note);
  }
  const wantedRows = JSON.stringify(
    Object.fromEntries(
      [...folded.values()]
        .sort((a, b) => a.id.localeCompare(b.id))
        .map((n) => [n.id, `${n.title}/${n.color}`]),
    ),
  );
  for (const device of devices) {
    const actual = JSON.stringify(device.rows());
    if (actual !== wantedRows)
      problems.push(`converge: ${device.name} shows ${actual}, server says ${wantedRows}`);
    const pending = device.db.getSyncStatus().pendingCount;
    if (pending) problems.push(`pending: ${device.name} has ${pending}`);
    checkOwn(device, "at the end");
    const parked = [...device.db.collections.deadletter.values()].map(
      (entry: any) =>
        `${entry.type} ${entry.key}=${entry.payload.title}/${entry.payload.color} ${entry.reason}`,
    );
    if (parked.length && !shared)
      problems.push(`selfConflict: ${device.name} parked ${parked.join(", ")}`);
    device.db.dispose();
  }
  if (process.env.SHOW_LOG)
    console.log(
      server.events
        .map(
          (event) =>
            `#${event.globalSeq} ${event.clientId?.slice(-4)} ${event.type} ${event.key}=${event.payload.title}/${event.payload.color}`,
        )
        .join("\n"),
    );
  return { seed, shared, options, trace, problems };
}

const failures: Awaited<ReturnType<typeof run>>[] = [];
const started = Date.now();
for (let seed = firstSeed; seed < firstSeed + runs; seed++) {
  const outcome = await run(seed);
  if (outcome.problems.length) failures.push(outcome);
}
console.log(`${failures.length} of ${runs} histories failed in ${Date.now() - started} ms`);
const kinds = new Map<string, number>();
for (const failure of failures)
  for (const kind of new Set(failure.problems.map((p) => p.split(/[ :]/)[0]!)))
    kinds.set(kind, (kinds.get(kind) ?? 0) + 1);
console.log(Object.fromEntries(kinds));
for (const kind of kinds.keys()) {
  const smallest = failures
    .filter((f) => f.problems.some((p) => p.startsWith(kind)))
    .sort((a, b) => a.trace.length - b.trace.length)[0]!;
  console.log(kind, JSON.stringify(smallest, null, 1));
}
process.exit(0);

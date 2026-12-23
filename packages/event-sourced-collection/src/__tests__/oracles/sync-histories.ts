/**
 * Shared parts of the oracle files in this folder: the histories, the model
 * and the driver. It registers no tests.
 *
 * A history is a list of steps on two devices and one in-memory server. The
 * model never looks at the library: it only remembers what each edit wrote.
 */
import { createCollection } from "@tanstack/db";
import {
  createNodeSQLitePersistence,
  persistedCollectionOptions,
} from "@tanstack/node-db-sqlite-persistence";
import Database from "better-sqlite3";
import fc from "fast-check";

import { createEventSourcedDB } from "../../core/create-event-sourced-db";
import type { ServerEvent, SyncTransport } from "../../core/types";
import { createMockSyncBackend, type MockSyncBackend } from "../../testing/mock-sync-backend";

export type Note = { id: string; title: string; color?: string };
type NoteDefs = { notes: { getKey: (note: Note) => string } };
export type Rows = Record<string, Note>;

const deviceNames = ["phone", "laptop"] as const;

const actions = [
  "write",
  "writeBoth",
  "clearColor",
  "remove",
  "compact",
  "prune",
  "sync",
  "reopen",
] as const;

/** What goes wrong, or what the user does, while a sync is running. */
const interruptions = [
  "none",
  "pushRefused",
  "pushAnswerLost",
  "cutOffAfterPush",
  "pullRefused",
  "editDuringPush",
  "editDuringPull",
] as const;

/** The server refuses the first push of the sync for good, as invalid. */
const rejections = ["rejected", "editDuringRejection"] as const;

export type Step = {
  device: number;
  action: (typeof actions)[number];
  row: number;
  field: "title" | "color";
  interruption: (typeof interruptions)[number] | (typeof rejections)[number];
};

export type SyncHistory = {
  compactOnWrite: boolean;
  recordLocalEchoes: boolean;
  conflictDetection: boolean;
  eventHistory: "all" | "onDemand";
  pullOverlap: number;
  pushBatchSize: number;
  pageSize: number;
  steps: Step[];
};

const anyStepWith = (drawnInterruptions: ReadonlyArray<Step["interruption"]>): fc.Arbitrary<Step> =>
  fc.record({
    device: fc.nat({ max: 1 }),
    action: fc.constantFrom(...actions),
    row: fc.nat({ max: 1 }),
    field: fc.constantFrom("title", "color"),
    interruption: fc.constantFrom(...drawnInterruptions),
  });

const anyHistoryOf = (anyStep: fc.Arbitrary<Step>): fc.Arbitrary<SyncHistory> =>
  fc.record({
    compactOnWrite: fc.boolean(),
    recordLocalEchoes: fc.boolean(),
    conflictDetection: fc.boolean(),
    eventHistory: fc.constantFrom("all", "onDemand"),
    pullOverlap: fc.nat({ max: 3 }),
    pushBatchSize: fc.integer({ min: 1, max: 3 }),
    pageSize: fc.integer({ min: 1, max: 4 }),
    steps: fc.array(anyStep, { minLength: 1, maxLength: 12 }),
  });

export const anySyncHistory = anyHistoryOf(anyStepWith(interruptions));

/** Also has syncs in which the server rejects edits. */
export const anyRejectingHistory = anyHistoryOf(
  anyStepWith([...interruptions, ...rejections, ...rejections]),
);

/**
 * Ends the history with an edit of every row. The server then owes the last edit
 * of each row, whatever it rejected before. Every edit stores the whole row.
 */
export function editEveryRowLast(history: SyncHistory): SyncHistory {
  const lastEdits = [0, 1].flatMap((device) => [0, 1].map((row) => step("write", { device, row })));
  return { ...history, conflictDetection: true, steps: [...history.steps, ...lastEdits] };
}

/** Shorthand for the steps of a constructed history. */
export function step(action: Step["action"], change: Partial<Step> = {}): Step {
  return { device: 0, action, row: 0, field: "title", interruption: "none", ...change };
}

export function withSteps(base: SyncHistory, ...steps: Step[]): SyncHistory {
  return { ...base, steps };
}

/** `owned`: each device has its own two rows. `shared`: both edit the same two. */
export type RowOwnership = "owned" | "shared";

function rowId(ownership: RowOwnership, deviceIndex: number, row: number): string {
  return ownership === "owned" ? `${deviceNames[deviceIndex]}-${row}` : `row-${row}`;
}

type Edit = {
  ids: string[];
  kind: "write" | "clearColor" | "remove";
  field: Step["field"];
  value: string;
};

/**
 * One edit inserts rows or updates rows, never both. When only one of two rows
 * exists, the edit is about the first row alone.
 */
function idsInOneEdit(edit: Edit, exists: (id: string) => boolean): string[] {
  return edit.ids.filter((id) => exists(id) === exists(edit.ids[0]!));
}

/** The edit a step makes. An edit during a sync writes one row. */
function editOf(ownership: RowOwnership, current: Step, stepIndex: number): Edit | null {
  const id = rowId(ownership, current.device, current.row);
  const edit: Edit = { ids: [id], kind: "write", field: current.field, value: `step ${stepIndex}` };
  if (current.action === "write") return edit;
  if (current.action === "remove" || current.action === "clearColor") {
    return { ...edit, kind: current.action };
  }
  if (current.action === "writeBoth") {
    return { ...edit, ids: [id, rowId(ownership, current.device, 1 - current.row)] };
  }
  const editsDuringSync =
    current.interruption === "editDuringPush" ||
    current.interruption === "editDuringPull" ||
    current.interruption === "editDuringRejection";
  return current.action === "sync" && editsDuringSync ? edit : null;
}

/**
 * Every edit stores the whole row. Writing an absent row fills every field;
 * writing a present row changes one field. Removing an absent row, or clearing
 * its color, does nothing.
 */
function applyEdit(rows: Rows, edit: Edit): Rows {
  const next = { ...rows };
  for (const id of idsInOneEdit(edit, (candidate) => candidate in rows)) {
    const current = rows[id];
    if (edit.kind === "remove") delete next[id];
    else if (edit.kind === "clearColor") {
      if (current) next[id] = { id, title: current.title };
    } else if (current) next[id] = { ...current, [edit.field]: edit.value };
    else next[id] = { id, title: edit.value, color: edit.value };
  }
  return next;
}

/**
 * Model for rows with one author: the rows each device wrote, after each step.
 * Syncs, outages and restarts are not in it, because none of them is an edit.
 */
export function rowsByAuthor(steps: ReadonlyArray<Step>): Rows[] {
  const rowsPerDevice: Rows[] = deviceNames.map(() => ({}));
  return steps.map((current, stepIndex) => {
    const edit = editOf("owned", current, stepIndex);
    if (edit) rowsPerDevice[current.device] = applyEdit(rowsPerDevice[current.device]!, edit);
    return rowsPerDevice[current.device]!;
  });
}

/** Rows of one device after the last of `steps`. */
export function lastRowsOf(steps: ReadonlyArray<Step>, device: number): Rows {
  const rowsAfterStep = rowsByAuthor(steps).filter((_, index) => steps[index]!.device === device);
  return rowsAfterStep.at(-1) ?? {};
}

/** Model for the server: its accepted events in order, the last one winning the whole row. */
export function foldServerLog(events: ReadonlyArray<ServerEvent>): Rows {
  const rows: Rows = {};
  for (const event of events) {
    if (event.type === "delete") delete rows[String(event.key)];
    else rows[String(event.key)] = noteOf(event.payload as Note);
  }
  return rows;
}

function noteOf({ id, title, color }: Note): Note {
  return color === undefined ? { id, title } : { id, title, color };
}

export type DeviceOptions = Omit<SyncHistory, "steps" | "pageSize">;

/** Thrown by the fake connection. Any other error is a failure of the library. */
export class SimulatedOutage extends Error {}

/** What a history needs from a library. */
export type OpenNotes = {
  rows: () => Rows;
  insert: (notes: Note[]) => Promise<void>;
  /** Stores these whole rows in one edit. A missing color removes the color. */
  replace: (notes: Note[]) => Promise<void>;
  remove: (ids: string[]) => Promise<void>;
  sync: () => Promise<void>;
  compact: () => Promise<void>;
  prune: () => Promise<void>;
  queued: () => Promise<number>;
  parked: () => Promise<string[]>;
  close: () => void;
};

export type OpenLibrary = (
  sqlite: Database.Database,
  sync: Required<Pick<SyncTransport, "push" | "pull">>,
  options: DeviceOptions,
) => Promise<OpenNotes>;

type Transport = Parameters<OpenLibrary>[1];

/** Opens `event-sourced-collection`, the library this package is about. */
export const openCollectionLibrary: OpenLibrary = async (sqlite, sync, options) => {
  const { compactOnWrite, recordLocalEchoes, conflictDetection } = options;
  const { eventHistory, pullOverlap, pushBatchSize } = options;
  const db = await createEventSourcedDB<NoteDefs>({
    sync,
    compactOnWrite,
    recordLocalEchoes,
    conflictDetection,
    eventHistory,
    pullOverlap,
    pushBatchSize,
    // No waiting between attempts, so a history never depends on the clock.
    retry: { baseDelayMs: 0, maxDelayMs: 0 },
    persistence: createNodeSQLitePersistence({ database: sqlite }),
    createCollection,
    persistedCollectionOptions,
    collections: { notes: { getKey: (note: Note) => note.id } },
  });
  const { notes, deadletter } = db.collections;
  return {
    rows: () => Object.fromEntries([...notes.values()].map((row) => [row.id, noteOf(row)])),
    insert: async (rows) => void (await notes.insert(rows).when("settled")),
    replace: async (rows) => {
      const ids = rows.map((row) => row.id);
      const edit = notes.update(ids, (drafts) => {
        for (const [index, draft] of drafts.entries()) {
          const { title, color } = rows[index]!;
          draft.title = title;
          if (color === undefined) delete draft.color;
          else draft.color = color;
        }
      });
      await edit.when("settled");
    },
    remove: async (ids) => void (await notes.delete(ids).when("settled")),
    sync: async () => void (await db.sync()),
    compact: async () => void (await db.compact()),
    prune: async () => void (await db.pruneSyncedEvents()),
    queued: async () => db.getSyncStatus().pendingCount,
    parked: async () =>
      [...deadletter.values()].map(({ type, key, reason }) => `${type} ${key}: ${reason}`),
    close: () => db.dispose(),
  };
};

/** The server from docs/usage.md: with conflict detection it refuses a stale base. */
export function createNoteServer(pageSize?: number): MockSyncBackend {
  const server: MockSyncBackend = createMockSyncBackend({
    pageSize,
    rejectPush: (event) => {
      if (!event.baseVersion) return undefined;
      if (server.events.some((stored) => stored.eventId === event.eventId)) return undefined;
      const head = server.events.filter((stored) => stored.key === event.key).at(-1);
      if (head?.eventId === event.baseVersion) return undefined;
      return { message: "Row changed since this edit", code: "CONFLICT", retryable: false };
    },
  });
  return server;
}

/** One device: a database file that survives a reopen, and a connection that can fail. */
export class Device {
  private notes: OpenNotes | null = null;
  private interruption: Step["interruption"] = "none";
  private isCutOff = false;
  private rejectsNextPush = false;
  private editDuringSync: Edit | null = null;

  constructor(
    private readonly server: MockSyncBackend,
    private readonly options: DeviceOptions,
    private readonly openLibrary: OpenLibrary = openCollectionLibrary,
    private readonly sqlite: Database.Database = new Database(":memory:"),
  ) {}

  private readonly transport: Transport = {
    push: async (events, context) => {
      if (this.interruption === "pushRefused") throw new SimulatedOutage("server unreachable");
      if (this.rejectsNextPush) return this.reject(events, context);
      const answer = await this.server.push!(events, context);
      if (this.interruption === "pushAnswerLost") throw new SimulatedOutage("answer lost");
      if (this.interruption === "cutOffAfterPush") {
        this.isCutOff = true;
        throw new SimulatedOutage("answer lost");
      }
      if (this.interruption === "editDuringPush") await this.makePendingEdit();
      return answer;
    },
    pull: async (since, context) => {
      if (this.interruption === "pullRefused" || this.isCutOff) {
        throw new SimulatedOutage("server unreachable");
      }
      const answer = await this.server.pull!(since, context);
      if (this.interruption === "editDuringPull") await this.makePendingEdit();
      return answer;
    },
  };

  /** Refuses new events. One the server already stored is confirmed. */
  private async reject(...[events, context]: Parameters<Transport["push"]>) {
    this.rejectsNextPush = false;
    const isStored = ({ eventId }: { eventId: string }) =>
      this.server.events.some((stored) => stored.eventId === eventId);
    const answer = await this.server.push!(events.filter(isStored), context);
    if (this.interruption === "editDuringRejection") await this.makePendingEdit();
    const failed = events
      .filter((event) => !isStored(event))
      .map(({ eventId }) => ({ eventId, message: "Invalid", retryable: false }));
    return { confirmed: "confirmed" in answer ? answer.confirmed : answer, failed };
  }

  get open(): OpenNotes {
    if (!this.notes) throw new Error("the device is not open");
    return this.notes;
  }

  async start(): Promise<void> {
    this.notes = await this.openLibrary(this.sqlite, this.transport, this.options);
  }

  close(): void {
    this.notes?.close();
    this.notes = null;
  }

  private async makePendingEdit(): Promise<void> {
    const edit = this.editDuringSync;
    this.editDuringSync = null;
    if (edit) await this.edit(edit);
  }

  private async edit(edit: Edit): Promise<void> {
    const before = this.open.rows();
    const after = applyEdit(before, edit);
    const ids = idsInOneEdit(edit, (id) => id in before);
    const written = ids.flatMap((id) => (after[id] ? [after[id]] : []));
    const removed = ids.filter((id) => id in before && !(id in after));
    if (removed.length > 0) await this.open.remove(removed);
    if (written.length === 0) return;
    if (written[0]!.id in before) await this.open.replace(written);
    else await this.open.insert(written);
  }

  /** Runs one step on rows that only this device edits. */
  async runOwned(current: Step, stepIndex: number): Promise<void> {
    await this.run(current, editOf("owned", current, stepIndex));
  }

  async run(current: Step, edit: Edit | null): Promise<void> {
    if (current.action === "reopen") {
      this.close();
      await this.start();
    } else if (current.action === "compact") {
      await this.open.compact();
    } else if (current.action === "prune") {
      await this.open.prune();
    } else if (current.action === "sync") {
      this.interruption = current.interruption;
      this.rejectsNextPush = rejections.some((rejection) => rejection === current.interruption);
      this.editDuringSync = edit;
      await this.open.sync();
      this.interruption = "none";
      this.isCutOff = false;
      this.rejectsNextPush = false;
      // The sync may have had nothing to push. The edit still happens.
      await this.makePendingEdit();
    } else if (edit) {
      await this.edit(edit);
    }
  }
}

/** Rounds of full syncs after the last step. One round leaves edits made during it unsent. */
const settlingRounds = 3;

/**
 * Runs a history on the real library. Records the acting device's rows after
 * each step. Then everything syncs without interruptions, and it records what
 * both devices and the server ended up with.
 */
export async function runSyncHistory(
  history: SyncHistory,
  ownership: RowOwnership,
  observe: (checkpoint: string, value: unknown) => void,
  openLibrary: OpenLibrary = openCollectionLibrary,
): Promise<void> {
  const server = createNoteServer(history.pageSize);
  const devices = deviceNames.map(() => new Device(server, history, openLibrary));
  try {
    for (const device of devices) await device.start();

    for (const [stepIndex, current] of history.steps.entries()) {
      const device = devices[current.device]!;
      await device.run(current, editOf(ownership, current, stepIndex));
      const ownPrefix = `${deviceNames[current.device]}-`;
      const ownRows = Object.entries(device.open.rows()).filter(([id]) => id.startsWith(ownPrefix));
      observe("after a step", { stepIndex, rows: Object.fromEntries(ownRows) });
    }

    for (let round = 0; round < settlingRounds; round++) {
      for (const device of devices) await device.open.sync();
    }
    observe(
      "settled server",
      server.events.map(({ type, key, payload }) => ({ type, key, payload })),
    );
    for (const [deviceIndex, { open }] of devices.entries()) {
      observe("settled device", {
        device: deviceNames[deviceIndex],
        rows: open.rows(),
        queued: await open.queued(),
        parked: await open.parked(),
      });
    }
  } catch (error) {
    observe("error", error instanceof Error ? error.message : String(error));
  } finally {
    for (const device of devices) device.close();
  }
}

/** Which risky situations a history contains, read from its steps alone. */
export function situationsIn(steps: ReadonlyArray<Step>): string[] {
  const situations = new Set<string>();
  for (const deviceIndex of deviceNames.keys()) {
    const own = steps.filter(({ device }) => device === deviceIndex);
    let written = false;
    let interrupted: Step | null = null;
    let removedAfterBoth = false;
    let wroteBoth = false;
    let cutOff = false;
    let pruned = false;
    let compacted = false;
    const writtenRows = new Set<number>();
    let sentRows = new Set<number>();
    let prunedRows = new Set<number>();
    let removedPrunedRow = false;
    for (const current of own) {
      const edits = current.action === "write" || current.action === "writeBoth";
      if (edits && interrupted && interrupted.row === current.row) {
        if (interrupted.interruption === "editDuringPush")
          situations.add("edit after edit during push");
        if (interrupted.interruption === "pushAnswerLost") situations.add("edit after lost answer");
        if (interrupted.interruption === "cutOffAfterPush")
          situations.add("edit after a cut-off push");
        if (interrupted.interruption === "pushRefused") {
          situations.add("edit after refused push");
          if (pruned) situations.add("edit after pruning and a refused push");
        }
      }
      if (edits && compacted) situations.add("edit after compact");
      if (edits && removedAfterBoth) situations.add("one of two rows removed and written again");
      if (current.action === "writeBoth") wroteBoth = true;
      if (current.action === "remove" && wroteBoth) removedAfterBoth = true;
      if (current.action === "prune" && interrupted) pruned = true;
      if (current.action === "write") writtenRows.add(current.row);
      if (current.action === "writeBoth") writtenRows.add(0).add(1);
      if (current.action === "prune") prunedRows = new Set(sentRows);
      if (current.action === "remove" && prunedRows.has(current.row)) removedPrunedRow = true;
      if (current.action === "compact" && removedPrunedRow) {
        situations.add("compact after removing a pruned row");
      }
      if (current.action === "compact" && written) compacted = true;
      if (current.action === "compact" && cutOff) situations.add("compact after a cut-off push");
      if (current.action === "sync") {
        cutOff = written && current.interruption === "cutOffAfterPush";
        if (written) interrupted = current;
        wroteBoth = false;
        removedAfterBoth = false;
        removedPrunedRow = false;
        if (current.interruption === "none") sentRows = new Set(writtenRows);
      }
      if (current.action === "reopen" && written) situations.add("reopened after an edit");
      if (edits) written = true;
    }
  }
  return [...situations];
}

/** The situations of rows that both devices edit. */
export function sharedSituationsIn(steps: ReadonlyArray<Step>): string[] {
  const situations = new Set<string>();
  const authors = new Set(
    steps.filter(({ action }) => action.startsWith("write")).map(({ device }) => device),
  );
  if (authors.size === 2) situations.add("both devices edited");

  for (const device of [0, 1]) {
    const waiting = new Set<number>();
    const onServer = new Set<number>();
    const pulled = new Set<number>();
    let removedPulledRow = false;
    for (const current of steps) {
      const isOwn = current.device === device;
      const syncs = current.action === "sync" && current.interruption === "none";
      if (!isOwn && current.action === "write") waiting.add(current.row);
      if (!isOwn && current.action === "writeBoth") waiting.add(0).add(1);
      if (!isOwn && syncs) for (const row of waiting) onServer.add(row);
      if (isOwn && syncs) for (const row of onServer) pulled.add(row);
      if (isOwn && current.action === "sync") removedPulledRow = false;
      if (isOwn && current.action === "remove" && pulled.has(current.row)) removedPulledRow = true;
      if (isOwn && current.action === "compact" && removedPulledRow) {
        situations.add("compact after removing a pulled row");
      }
    }
  }
  return [...situations];
}

/** The situations around a rejected edit. */
export function rejectionSituationsIn(steps: ReadonlyArray<Step>): string[] {
  const situations = new Set<string>();
  for (const device of [0, 1]) {
    const queuedEdits = [0, 0];
    for (const current of steps.filter((item) => item.device === device)) {
      if (current.action === "write") queuedEdits[current.row]! += 1;
      if (current.action === "writeBoth") queuedEdits.forEach((_, row) => (queuedEdits[row]! += 1));
      if (current.action !== "sync") continue;
      const editedDuring = current.interruption === "editDuringRejection";
      if (editedDuring && queuedEdits[current.row]! > 0) situations.add("edit during a rejection");
      if (current.interruption === "rejected" && queuedEdits.some((count) => count > 1)) {
        situations.add("several edits queued before a rejection");
      }
      queuedEdits.fill(0);
    }
  }
  return [...situations];
}

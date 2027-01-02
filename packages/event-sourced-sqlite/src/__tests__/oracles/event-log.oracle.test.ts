/**
 * This oracle owns what the engine may do to a user's rows: an edit stays
 * visible, reaches the server and survives a crash, and all devices end up the
 * same. It is checked on a live TanStack query and on the log of the server.
 *
 * ```ts
 * notes.update("a", rename); await engine.sync() // → "a" still has the new name
 * await engine.sync()                            // → the server has it, nothing is parked
 * await engine.sync() // on every device         // → every device shows what the server accepted last
 * // killed at any commit → reopened, the last edit is there completely or not at all
 * ```
 *
 * What does a row show when another device's change arrives before your edit of
 * it was sent? Your edit: the server will order it later, so it wins in the end.
 *
 * The histories and the driver come from `event-sourced-collection`, which
 * speaks the same protocol. The model only remembers what each edit wrote.
 *
 * Limits: one tab, one collection, and better-sqlite3 as the driver.
 */
import { differs, oracleProperty, pass, violation, type Observation } from "@tanstack/oracles";

import {
  crashDuringLastStep,
  nextEditStep,
  type Reopened,
} from "../../../../event-sourced-collection/src/__tests__/oracles/crash-histories";
import {
  bothEdit,
  dieInCompactAfterPrune,
  dieInUpdate,
  editDuringPush,
  editDuringRejection,
  riskyCrashes,
  riskyRejections,
  riskySharedSyncs,
  riskySyncs,
} from "../../../../event-sourced-collection/src/__tests__/oracles/risky-histories";
import {
  anyRejectingHistory,
  anySyncHistory,
  editEveryRowLast,
  foldServerLog,
  lastRowsOf,
  rejectionSituationsIn,
  rowsByAuthor,
  runSyncHistory,
  sharedSituationsIn,
  situationsIn,
  type Rows,
  type SyncHistory,
} from "../../../../event-sourced-collection/src/__tests__/oracles/sync-histories";
import { openSqliteLibrary } from "./sqlite-library";

type AfterStep = { stepIndex: number; rows: Rows };
type ServerLog = Parameters<typeof foldServerLog>[0];
type SettledDevice = { device: string; rows: Rows; queued: number; parked: string[] };

function valuesAt<T>(trace: ReadonlyArray<Observation>, checkpoint: string): T[] {
  return trace.filter((item) => item.checkpoint === checkpoint).map((item) => item.value as T);
}

const settledRows = (trace: ReadonlyArray<Observation>) =>
  foldServerLog(valuesAt<ServerLog>(trace, "settled server")[0] ?? []);

const settledDevices = (trace: ReadonlyArray<Observation>) =>
  valuesAt<SettledDevice>(trace, "settled device");

const drawn = { arbitrary: anySyncHistory, runs: 25, fixedSeeds: [1], bases: 1, drawnBases: 1 };

oracleProperty({
  id: "sqlite-edits-stay-and-reach-the-server",
  owns: ["src/schema.ts", "src/outbox.ts", "src/push.ts", "src/apply-remote.ts"],
  law: {
    statement:
      "For every row that one device edits, that device shows its last edit after every step. Once syncs succeed, the server and both devices have it, the queue is empty and nothing is parked.",
    authority:
      'README: "A pulled event for a row with unsent edits waits in es_inbox. The server will order the local edit after it, so the row keeps showing the edit".',
    limits: "Not covered: servers that refuse an edit for another reason than a stale base.",
  },
  histories: {
    ...drawn,
    states: riskySyncs.flatMap(({ enters }) => enters),
    constructed: riskySyncs,
  },
  reached: ({ steps }) => situationsIn(steps),
  model: ({ steps }) => ({
    afterStep: rowsByAuthor(steps),
    settled: { ...lastRowsOf(steps, 0), ...lastRowsOf(steps, 1) },
  }),
  driver: (history, observe) => runSyncHistory(history, "owned", observe, openSqliteLibrary),
  check: (_history, trace, { afterStep, settled }) => {
    const law = "edits stay and reach the server";
    const failed = differs("no error", law, valuesAt(trace, "error"), []);
    if (failed) return failed;
    for (const { stepIndex, rows } of valuesAt<AfterStep>(trace, "after a step")) {
      const difference = differs(`after step ${stepIndex}`, law, rows, afterStep[stepIndex]);
      if (difference) return difference;
    }
    for (const { device, ...seen } of settledDevices(trace)) {
      const difference = differs(device, law, seen, { rows: settled, queued: 0, parked: [] });
      if (difference) return difference;
    }
    return differs("server", law, settledRows(trace), settled) ?? pass;
  },
  calibrations: [
    {
      name: "the server never gets the last event",
      law: "edits stay and reach the server",
      history: { constructed: editDuringPush.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "settled server"
            ? { ...item, value: (item.value as unknown[]).slice(0, -1) }
            : item,
        ),
    },
  ],
});

oracleProperty({
  id: "sqlite-devices-converge",
  owns: ["src/apply-remote.ts"],
  law: {
    statement:
      "For every row that both devices edit, once syncs succeed, every device shows the fold of the server's log.",
    authority:
      'event-sourced-collection, docs/sync.md: "The event that reaches the server last (highest global_seq) wins the whole row".',
    limits: "Conflict detection is off: an edit the server refused stays visible on its device.",
  },
  histories: {
    ...drawn,
    states: riskySharedSyncs.flatMap(({ enters }) => enters),
    constructed: riskySharedSyncs,
  },
  resolve: (history): SyncHistory => ({ ...history, conflictDetection: false }),
  reached: ({ steps }) => sharedSituationsIn(steps),
  model: (_history, trace) => settledRows(trace),
  driver: (history, observe) => runSyncHistory(history, "shared", observe, openSqliteLibrary),
  check: (_history, trace, expectedRows) => {
    const law = "devices converge";
    const failed = differs("no error", law, valuesAt(trace, "error"), []);
    if (failed) return failed;
    for (const { device, rows } of settledDevices(trace)) {
      const difference = differs(device, law, rows, expectedRows);
      if (difference) return difference;
    }
    return pass;
  },
  calibrations: [
    {
      name: "one device keeps an empty copy",
      law: "devices converge",
      history: { constructed: bothEdit.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "settled device"
            ? { ...item, value: { ...(item.value as SettledDevice), rows: {} } }
            : item,
        ),
    },
  ],
});

oracleProperty({
  id: "sqlite-crash-costs-at-most-the-running-edit",
  owns: ["src/event-log.ts", "src/database.ts", "src/sync-lock.ts"],
  law: {
    statement:
      "For every commit during an edit or a sync, the reopened device shows the rows from before or after that step. After a sync the server has the same rows and the queue is empty. The next edit reaches the server.",
    authority:
      'README: "Here one SQLite transaction covers a row and its event, so there is nothing to recover".',
    limits: "One device. A crash inside a commit is left to SQLite.",
  },
  histories: {
    ...drawn,
    states: [
      "killed during an edit",
      "killed during a sync",
      "one of two rows removed and written again",
    ],
    measured: riskySyncs.flatMap(({ enters }) => enters),
    // `compact` commits nothing here, so there is no moment to be killed in.
    constructed: riskyCrashes.filter((history) => history !== dieInCompactAfterPrune),
  },
  resolve: (history): SyncHistory => ({
    ...history,
    steps: history.steps.map((item) => ({ ...item, device: 0 })),
  }),
  reached: ({ steps }) => {
    const last = steps.at(-1)!;
    const situations = situationsIn(steps);
    const isEdit = last.action.startsWith("write") || last.action === "clearColor";
    if (isEdit) situations.push("killed during an edit");
    if (last.action === "sync" && steps.length > 1) situations.push("killed during a sync");
    return situations;
  },
  model: ({ steps }) => ({
    before: lastRowsOf(steps.slice(0, -1), 0),
    after: lastRowsOf(steps, 0),
  }),
  driver: (history, observe) => crashDuringLastStep(history, observe, openSqliteLibrary),
  check: (_history, trace, { before, after }) => {
    const law = "a crash costs at most the running edit";
    const failed = differs("no error", law, valuesAt(trace, "error"), []);
    if (failed) return failed;
    for (const { commit, opened, synced, queued, server, nextEdit } of valuesAt<Reopened>(
      trace,
      "reopened",
    )) {
      const checkpoint = `killed after commit ${commit + 1}`;
      const isBefore = differs(checkpoint, law, opened, before) === undefined;
      const isAfter = differs(checkpoint, law, opened, after) === undefined;
      if (!isBefore && !isAfter) {
        return violation(checkpoint, "neither the rows before nor after the step", law, {
          actual: opened,
          expected: after,
        });
      }
      const difference =
        differs(checkpoint, law, { server, queued }, { server: synced, queued: 0 }) ??
        differs(checkpoint, law, nextEdit, {
          shown: nextEdit.server,
          server: nextEdit.server,
          lastTitle: `step ${nextEditStep}`,
          unsent: 0,
        });
      if (difference) return difference;
    }
    return pass;
  },
  calibrations: [
    {
      name: "the reopened device shows nothing",
      law: "a crash costs at most the running edit",
      history: { constructed: dieInUpdate.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "reopened"
            ? { ...item, value: { ...(item.value as Reopened), opened: { x: {} } } }
            : item,
        ),
    },
  ],
});

oracleProperty({
  id: "sqlite-a-rejection-blocks-nothing",
  owns: ["src/push.ts"],
  law: {
    statement:
      "After the server rejected edits of a row as invalid, the next valid edit of that row reaches the server. A row with one author never gets a conflict.",
    authority:
      'event-sourced-collection, README, Row Watermarks and Conflict Detection: "later writes do not use a server-rejected event ID as their base".',
    limits: "Rejections are final, not retryable. The rejected edits themselves are parked.",
  },
  histories: {
    ...drawn,
    arbitrary: anyRejectingHistory,
    states: riskyRejections.flatMap(({ enters }) => enters),
    constructed: riskyRejections,
  },
  resolve: editEveryRowLast,
  reached: ({ steps }) => rejectionSituationsIn(steps),
  model: ({ steps }) => ({ ...lastRowsOf(steps, 0), ...lastRowsOf(steps, 1) }),
  driver: (history, observe) => runSyncHistory(history, "owned", observe, openSqliteLibrary),
  check: (_history, trace, expectedRows) => {
    const law = "a rejection blocks nothing";
    const failed =
      differs("no error", law, valuesAt(trace, "error"), []) ??
      differs("server", law, settledRows(trace), expectedRows);
    if (failed) return failed;
    for (const { device, rows, queued, parked } of valuesAt<SettledDevice>(
      trace,
      "settled device",
    )) {
      const conflicts = parked.filter((letter) => !letter.endsWith(": rejected"));
      const owed = { rows: expectedRows, queued: 0, conflicts: [] };
      const difference = differs(device, law, { rows, queued, conflicts }, owed);
      if (difference) return difference;
    }
    return pass;
  },
  calibrations: [
    {
      name: "the later edit is parked as a conflict",
      law: "a rejection blocks nothing",
      history: { constructed: editDuringRejection.name },
      corrupt: (trace) =>
        trace.map((item) =>
          item.checkpoint === "settled device"
            ? {
                ...item,
                value: { ...(item.value as SettledDevice), parked: ["update a: conflict"] },
              }
            : item,
        ),
    },
  ],
});
